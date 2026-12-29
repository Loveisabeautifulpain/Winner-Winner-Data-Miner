"""Run the selected test command with disposable loopback services."""
import os
from pathlib import Path
import socket
import subprocess
import sys
import time

KAFKA = Path('/opt/kafka/bin')
PG = Path('/usr/lib/postgresql/15/bin')


def broker():
    config = Path('/tmp/kraft.properties')
    config.write_text("""process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9093
listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
advertised.listeners=PLAINTEXT://127.0.0.1:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
log.dirs=/tmp/kraft
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
""")
    subprocess.run([KAFKA/'kafka-storage.sh', 'format', '-t', 'MkU3OEVBNTcwNTJENDM2Qk', '-c', config], check=True)
    os.environ['WWDM_KAFKA'] = '127.0.0.1:9092'
    os.environ['WWDM_KAFKA_CONFIG'] = str(config)
    with open('/tmp/broker.log','w') as stream:
        process = subprocess.Popen([KAFKA/'kafka-server-start.sh', config], stdout=stream, stderr=stream)
    for _ in range(120):
        if process.poll() is not None:
            break
        try:
            with socket.create_connection(('127.0.0.1',9092), timeout=1):
                os.environ['WWDM_KAFKA_PID'] = str(process.pid)
                print('KAFKA_OK', flush=True)
                return
        except OSError:
            time.sleep(.5)
    raise RuntimeError(Path('/tmp/broker.log').read_text()[-1500:])


def postgres():
    data = '/tmp/pgdata'
    subprocess.run([PG/'initdb', '-D', data, '-U', 'wwdm', '-A', 'trust', '--no-locale', '-E', 'UTF8'], check=True)
    subprocess.run([PG/'pg_ctl', '-D', data, '-l', '/tmp/pg.log', '-o',
                    '-k /tmp -h 127.0.0.1', '-w', 'start'], check=True)
    os.environ['WWDM_PG_DSN'] = 'postgresql://wwdm@127.0.0.1/postgres'
    import psycopg
    with psycopg.connect(os.environ['WWDM_PG_DSN']) as conn:
        print('POSTGRES_OK', conn.execute('SHOW server_version').fetchone()[0], flush=True)


if __name__ == '__main__':
    if {name for _, name in socket.if_nameindex()} != {'lo'} or os.geteuid() == 0:
        raise RuntimeError('Expected offline non-root container')
    if KAFKA.exists():
        broker()
    if PG.exists():
        postgres()
    # PID 1 exits with unittest. Docker removes services and their tmpfs together.
    os.execv(sys.executable, [sys.executable, *sys.argv[1:]])
