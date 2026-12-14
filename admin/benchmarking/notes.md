# July 31 2026
  * Test: 10000 lass alerts on arbutus VM instance with 100 gb default volume, lassbroker is local to fastdb instance, fastdb deployed with docker compose
    * run `python src/services/brokerconsumer.py tests/services/brokerconsumer_lass.yaml`
        * time: 53s for 10000 alerts = 188.68 alerts/s
            * store time and wrangle time seem a lot longer

# Aug 3
  * sourceimporter with 60000 alerts: 485 s
  * sourceimporter with 10000 alerts: 50 s

# Aug 4
  * batch alerts with lass to avoid ram running out
    * `lass -n 1000000 -b 10000`
    * takes a few seconds for the consumer to start downloading alerts
  * brokerconsumer && sourceimporter. Kinda ran out of disk space and crashed during sourceimporter
    * But unsure of amount of alerts, interrupted it when the disk space starting running out
    * about 17 minutes to ingest the alerts according to log. 
    * seems like source importer was taking a lot longer, especially on the thumbnail step?
    * `python src/services/source_importer.py -v -c fastdb_lass_test 2> /logs/source_importer.log`
      * Need to use -v for verbose logging and 2> to pipe stderr

# Aug 5
  * actually ingested 1 million alerts, and checked the size of the mongo collection was 1 million
  * start 2026-08-05 15:04:12 
  * end   2026-08-05 16:45:12
  * About 1 hour 40 mins to ingest 1 million alerts
  * implies approx 11.6 hours just to injest 7 million alerts

# Aug 6
  * the cutouts take a long time with sourceimporter. 
  * All the object and source rows are done in about 6 minutes
  * mongo's RAM usage is quite high, hovering around 14 gb while postgres is at 3gb (32 gb total)
  * unstable performance of sourceimporter

# Aug 10
  * 100,000 alert test. Both brokerconsumer and sourceimporter completed without issues.

# Aug 20
  * Implemented batching by time in source_importer
  * `docker cp` to copy the logs out of the container
  * `scp` to copy the out of the VM
  * Running 1,000,000 alert test with batching. I think there are some old alerts in the mongo db
  * Trying batches of 5 minutes
    * `python src/services/source_importer.py -v -c fastdb_lass_test -b 5 2> /logs/source_importer.log`
  * "linking to existing root diaobjects" and "aggregating cutouts to mongo source_thumbnails collection" grow quite a bit in time as the db grows
    * from 2 minutes to 20+ minutes over the course of the million alerts run

# Aug 25
  * Repeat 1e6 test with realistic ra/dec to maybe avoid cone search slowdown
  * docker network cleanup:
    ```
    docker network connect fastdb_default lassbroker
    docker network disconnect lassnet lassbroker
    docker network rm lassnet
    ```
  * run in background: ctrl+z and `bg` and maybe also `disown`
  * `TypeError: can't subtract offset-naive and offset-aware datetimes` 
    * ^ easy fix just use rob's util function
  * Weird bug that disappeared on a re-run. I think it has happened twice now.
    ```
    [2026-08-25 19:08:19.345 - DEBUG] - Updating diasource_import_time...
    [2026-08-25 19:08:19.381 - ERROR] - Exception:
    Traceback (most recent call last):
      File "/code/src/services/source_importer.py", line 912, in import_from_mongo
        dbcon.execute( "INSERT INTO diasource_import_time(collection,t) "
        ~~~~~~~~~~~~~^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                    "VALUES(%(col)s,%(t)s)",
                    ^^^^^^^^^^^^^^^^^^^^^^^^
                    { 't': tf, 'col': self.collection_base_name } )
                    ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
      File "/fastdb/db.py", line 387, in execute
        self.execute_nofetch( q, subdict, echo=echo, explain=explain, analyze=False )
        ~~~~~~~~~~~~~~~~~~~~^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
      File "/fastdb/db.py", line 338, in execute_nofetch
        self.cursor.execute( q, subdict )
        ~~~~~~~~~~~~~~~~~~~^^^^^^^^^^^^^^
      File "/venv/lib/python3.13/site-packages/psycopg/cursor.py", line 117, in execute
        raise ex.with_traceback(None)
    psycopg.errors.UniqueViolation: duplicate key value violates unique constraint "diasource_import_time_pkey"
    DETAIL:  Key (collection)=(fastdb_lass_test) already exists.
    
    [2026-08-25 19:08:19.381 - ERROR] - Fail.
    ^C
    root@481a2809c3e6:/code# tail -f /logs/source-importer-aug25.log
        ~~~~~~~~~~~~~~~~~~~~^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
      File "/fastdb/db.py", line 338, in execute_nofetch
        self.cursor.execute( q, subdict )
        ~~~~~~~~~~~~~~~~~~~^^^^^^^^^^^^^^
      File "/venv/lib/python3.13/site-packages/psycopg/cursor.py", line 117, in execute
        raise ex.with_traceback(None)
    psycopg.errors.UniqueViolation: duplicate key value violates unique constraint "diasource_import_time_pkey"
    DETAIL:  Key (collection)=(fastdb_lass_test) already exists.
    ```
