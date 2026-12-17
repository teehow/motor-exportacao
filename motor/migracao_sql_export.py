from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, suppress
from queue import Empty, Full, Queue
from threading import Event, Lock
from time import perf_counter
from uuid import uuid4

import pandas as pd


def iter_parallel_project_batches(connect, snapshot, workers, blocks, read_block):
    pending = Queue()
    for task in enumerate(blocks, start=1):
        pending.put(task)
    # Bound the prefetched batches; only the consumer writes the final Parquet.
    results = Queue(maxsize=workers * 2)
    stopped = Event()
    active = []
    lock = Lock()

    def publish(item):
        while not stopped.is_set():
            try:
                results.put(item, timeout=0.25)
                return True
            except Full:
                continue
        return False

    def work():
        try:
            with closing(connect()) as conn:
                with lock:
                    if stopped.is_set():
                        return
                    active.append(conn)
                try:
                    conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
                    # A conexao somente leitura fecha sem enviar COMMIT pelo tunel.
                    with conn.cursor() as cur:
                        cur.execute("SET TRANSACTION SNAPSHOT %s", (snapshot,))
                    while not stopped.is_set():
                        try:
                            block_index, ids = pending.get_nowait()
                        except Empty:
                            break
                        with closing(read_block(conn, block_index, ids)) as batches:
                            for batch in batches:
                                if not publish(batch):
                                    return
                finally:
                    with lock:
                        active.remove(conn)
        except Exception as exc:
            publish(exc)
        finally:
            publish(None)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(work) for _ in range(workers)]
        remaining = workers
        try:
            while remaining:
                item = results.get()
                if item is None:
                    remaining -= 1
                elif isinstance(item, Exception):
                    raise item
                else:
                    yield item
            for future in futures:
                future.result()
        finally:
            stopped.set()
            with lock:
                for conn in active:
                    with suppress(Exception):
                        conn.cancel()


def iter_project_rows(conn, connect, workers, blocks, sql, params, chunksize, logger):
    def read_block(connection, index, ids):
        started = perf_counter()
        total = 0
        logger.info("Bloco %s/%s: projetos=%s", index, len(blocks), ids)
        with connection.cursor(name=f"export_projetos_{index}") as cursor:
            cursor.itersize = chunksize
            cursor.execute(sql, dict(params, project_ids=ids))
            while True:
                fetch_started = perf_counter()
                rows = cursor.fetchmany(chunksize)
                elapsed = perf_counter() - fetch_started
                logger.info("Busca PostgreSQL: bloco %s/%s; %s linhas; %.3fs",
                            index, len(blocks), len(rows), elapsed)
                total += len(rows)
                yield rows, [column[0] for column in cursor.description] if rows else None, elapsed
                if not rows:
                    break
        logger.info("Bloco %s/%s concluido: %s registros em %.2fs.",
                    index, len(blocks), total, perf_counter() - started)

    parallel = min(workers, len(blocks))
    if parallel > 1:
        logger.info("Consultas simultaneas: %s. Os tempos de leitura podem se sobrepor.", parallel)
        with conn.cursor() as cursor:
            cursor.execute("SELECT pg_export_snapshot()")
            snapshot = cursor.fetchone()[0]
        yield from iter_parallel_project_batches(connect, snapshot, parallel, blocks, read_block)
    else:
        for index, ids in enumerate(blocks, start=1):
            yield from read_block(conn, index, ids)


def iter_sql_chunks(sql, conn, params=None, chunksize=50000):
    if chunksize <= 0:
        raise ValueError("O tamanho do lote precisa ser maior que zero.")
    with conn.cursor(name=f"export_{uuid4().hex}") as cursor:
        cursor.itersize = chunksize
        cursor.execute(sql, params)
        yielded = False
        while True:
            rows = cursor.fetchmany(chunksize)
            columns = [column[0] for column in cursor.description]
            if not rows:
                if not yielded:
                    yield pd.DataFrame(columns=columns)
                break
            # Mantem a conversao de Decimal usada por read_sql_query.
            yield pd.DataFrame.from_records(rows, columns=columns, coerce_float=True)
            yielded = True


def read_sql_dataframe(sql, conn, params=None):
    return pd.concat(iter_sql_chunks(sql, conn, params), ignore_index=True)
