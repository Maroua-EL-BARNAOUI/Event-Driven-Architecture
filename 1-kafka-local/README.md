# 1. Kafka et ZooKeeper en local

Commandes PowerShell à lancer depuis la racine du dépôt sous Windows avec Java 17 ou plus. Apache Kafka 3.9.2 prend en charge le mode ZooKeeper demandé dans l’activité. [Archive officielle](https://archive.apache.org/dist/kafka/3.9.2/)

## Télécharger et préparer Kafka

```powershell
New-Item -ItemType Directory -Force .work | Out-Null
$base = 'https://archive.apache.org/dist/kafka/3.9.2/kafka_2.13-3.9.2.tgz'
$archive = '.work/kafka_2.13-3.9.2.tgz'
curl.exe -fLsS $base -o $archive
curl.exe -fLsS "$base.sha512" -o "$archive.sha512"
$actual = (Get-FileHash -Algorithm SHA512 $archive).Hash
$expected = ((Get-Content -Raw "$archive.sha512") -replace '^.*?:\s*','' -replace '\s','')
if ($actual -ne $expected) { throw 'SHA-512 différent' }
tar.exe -xf $archive -C .work
```

Les scripts Kafka pour Windows ajoutent chaque bibliothèque au classpath. Dans le dossier de travail de l’activité, cette liste dépasse la limite de `cmd.exe`. La modification suivante demande à Java de charger le même dossier de bibliothèques avec `libs\*` dans la copie extraite.

```powershell
$kafka = '.work/kafka_2.13-3.9.2'
$runner = "$kafka/bin/windows/kafka-run-class.bat"
$source = Get-Content -Raw $runner
$pattern = '(?m)^for %%i in \("%BASE_DIR%\\libs\\\*"\) do \(\r?\n[ \t]*call :concat "%%i"\r?\n\)'
$patched = $source -replace $pattern, 'set "CLASSPATH=%BASE_DIR%\libs\*"'
if ($patched -eq $source) { throw 'Bloc libs introuvable ou déjà modifié' }
Set-Content -LiteralPath $runner -Value $patched -Encoding ascii -NoNewline

(Get-Content "$kafka/config/zookeeper.properties").Replace(
    'dataDir=/tmp/zookeeper', 'dataDir=.work/zookeeper-data'
) | Set-Content .work/zookeeper.properties
(Get-Content "$kafka/config/server.properties").Replace(
    'log.dirs=/tmp/kafka-logs', 'log.dirs=.work/kafka-logs'
).Replace(
    '#listeners=PLAINTEXT://:9092', 'listeners=PLAINTEXT://127.0.0.1:9092'
).Replace(
    '#advertised.listeners=PLAINTEXT://your.host.name:9092', 'advertised.listeners=PLAINTEXT://localhost:9092'
) | Set-Content .work/server.properties
```

## Démarrer les deux services

Dans un premier terminal, démarrer ZooKeeper et attendre l’ouverture du port 2181.

```powershell
$env:KAFKA_HEAP_OPTS = '-Xms128M -Xmx256M'
.\.work\kafka_2.13-3.9.2\bin\windows\zookeeper-server-start.bat .work\zookeeper.properties
```

Dans un deuxième terminal, démarrer le broker et attendre le message `[KafkaServer id=0] started`.

```powershell
$env:KAFKA_HEAP_OPTS = '-Xms256M -Xmx512M'
.\.work\kafka_2.13-3.9.2\bin\windows\kafka-server-start.bat .work\server.properties
```

## Envoyer et lire trois messages

Dans un troisième terminal, créer le topic et envoyer les messages. L’option `acks=all` attend l’accusé de réception du broker.

```powershell
$bin = '.\.work\kafka_2.13-3.9.2\bin\windows'
& "$bin\kafka-topics.bat" --bootstrap-server localhost:9092 --create --if-not-exists --topic test-topic --partitions 1 --replication-factor 1
'Local - premier message', 'Local - deuxieme message', 'Local - troisieme message' |
    & "$bin\kafka-console-producer.bat" --bootstrap-server localhost:9092 --topic test-topic --producer-property acks=all
& "$bin\kafka-console-consumer.bat" --bootstrap-server localhost:9092 --topic test-topic --from-beginning --max-messages 3 --timeout-ms 15000
```

Pour arrêter les deux services proprement, utiliser `Ctrl+C` dans le terminal Kafka, attendre l’arrêt du broker, puis utiliser `Ctrl+C` dans le terminal ZooKeeper. Si `cmd.exe` demande de terminer le fichier de commandes, confirmer. Vérifier que les ports sont libérés avant de lancer Docker.

```powershell
Get-NetTCPConnection -LocalPort 2181,9092 -State Listen -ErrorAction SilentlyContinue
```
