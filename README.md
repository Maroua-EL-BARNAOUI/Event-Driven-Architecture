# Activité pratique n° 3 · Event-Driven Architecture

L’activité met en place un broker Apache Kafka, vérifie les échanges en ligne de commande, puis traite des événements de navigation avec Spring Cloud Stream et Kafka Streams. Un tableau de bord affiche les compteurs par page en temps réel.

## Architecture

```mermaid
flowchart LR
    REST["GET /publish · StreamBridge"] --> T1["Topic T1"]
    T1 --> CONSUMER["Consumer · logs"]
    SUPPLIER["Supplier · 1 événement/s"] --> T2["Topic T2"]
    REST -. "topic=T2" .-> T2
    T2 --> STREAMS["Kafka Streams · durée > 100 ms"]
    STREAMS --> T3["Topic T3 · compteurs"]
    STREAMS --> STORE[("page-count")]
    STORE --> SSE["GET /analytics · SSE"]
    SSE --> WEB["Chart.js · tableau de bord"]
```

## Prérequis

- Java 17 ou plus et Apache Maven. Le projet compile avec la cible Java 17.
- Docker Desktop avec le moteur Linux démarré et Docker Compose. Pour les commandes ci-dessous, utiliser PowerShell sous Windows.
- Les ports hôte `2181` et `9092` pour Kafka local, puis `9092` pour Docker et `8080` pour Spring Boot.
- Un accès Internet pour le téléchargement de Kafka, des images, des dépendances Maven et de Chart.js.

Spring Boot 3.5.13 est la version de référence de Spring Cloud 2025.0.2, qui fournit Spring Cloud Stream 4.3.2. [Annonce Spring Cloud](https://spring.io/blog/2026/04/02/spring-cloud-2025-0-2-aka-northfields-has-been-released/)

Les tests ont été exécutés sous Windows 11 avec Java 21.0.2, Maven 3.9.12, Docker Engine 29.8.0 et Docker Compose 5.5.1.

## Partie 1 · Kafka en local

Apache Kafka 3.9.2 a été téléchargé et vérifié par SHA-512. Cette version prend en charge ZooKeeper. Sous Windows, le lanceur de la copie extraite a été ajusté pour développer le classpath côté Java. Les commandes complètes figurent dans le [guide Kafka local](1-kafka-local/README.md).

![Démarrage de ZooKeeper et de Kafka 3.9.2, puis libération des ports](docs/img/01-kafka-local-demarrage.png)

Le producteur a envoyé trois messages à `test-topic` et le consommateur les a tous lus dans le même ordre. Le broker a ensuite terminé son arrêt et les deux ports ont été libérés.

![Envoi et lecture de trois messages sur le broker local](docs/img/02-kafka-local-console.png)

## Partie 2 · Kafka avec Docker Compose

Le [fichier Compose](2-kafka-docker/docker-compose.yml) utilise `cp-zookeeper:7.5.0` et `cp-kafka:7.5.0`. Ces images, déjà présentes dans Docker Desktop, ont été retenues après une erreur d’extraction des images 7.9.11. Le broker annonce `kafka-broker:29092` aux conteneurs du réseau Compose et `localhost:9092` aux programmes Windows. Les contrôles de santé vérifient la disponibilité de ZooKeeper et de Kafka. [Configuration des images Confluent 7.5](https://docs.confluent.io/platform/7.5/installation/docker/config-reference.html)

```powershell
$compose = '2-kafka-docker/docker-compose.yml'
docker compose -f $compose up -d --wait
docker ps --filter 'label=com.docker.compose.project=event-driven-architecture'
$broker = docker compose -f $compose ps --format '{{.Name}}' kafka-broker
```

![Fichier Docker Compose et état des deux conteneurs](docs/img/03-docker-compose.png)

```powershell
docker exec $broker kafka-topics --bootstrap-server kafka-broker:29092 --create --if-not-exists --topic test-topic --partitions 1 --replication-factor 1
docker exec -it $broker bash -c "printf '%s\n' 'Docker - premier message' 'Docker - deuxieme message' 'Docker - troisieme message' | kafka-console-producer --bootstrap-server kafka-broker:29092 --topic test-topic --producer-property acks=all"
docker exec -it $broker kafka-console-consumer --bootstrap-server kafka-broker:29092 --topic test-topic --partition 0 --offset earliest --max-messages 3 --timeout-ms 60000
```

![Envoi et lecture des messages dans le conteneur Kafka](docs/img/04-kafka-docker-console.png)

Les deux conteneurs sont passés à l’état `healthy`. Le consommateur a lu les trois messages dans l’ordre depuis la partition 0. Kafka Docker tourne pendant toute la partie Spring.

## Partie 3 · Spring Cloud Stream et Kafka Streams

`PageEvent` contient `name`, `user`, `date` et `duration` en millisecondes. `StreamBridge` transmet le JSON au topic sélectionné par `/publish`, parmi `T1` et `T2`. Le consumer journalise les événements de `T1` et le supplier émet vers `T2` avec un délai de 1 000 ms.

```powershell
curl.exe -fsS 'http://localhost:8080/publish?name=P1&topic=T1'
```

![Réponse de curl et réception du même événement dans le consumer](docs/img/05-publish-consumer.png)

![Réponse JSON de l’endpoint publish dans Chromium](docs/img/09-endpoint-publish.png)

```powershell
docker exec $broker kafka-console-consumer --bootstrap-server kafka-broker:29092 --topic T2 --max-messages 5 --timeout-ms 15000
```

![Émissions successives du supplier et événements JSON consommés sur T2](docs/img/06-supplier-t2.png)

Le log du consumer correspond à la réponse HTTP et cinq événements JSON consécutifs ont été lus sur `T2`.

La fonction Kafka Streams filtre les durées strictement supérieures à 100 ms et agrège par nom de page sur des fenêtres de cinq secondes décalées d’une seconde (`TimeWindows.advanceBy`). Le magasin `page-count` conserve une minute de fenêtres en mémoire et Kafka Streams journalise les mises à jour dans Kafka pour restaurer son état au redémarrage. Le topic `T3` reçoit les compteurs avec une clé `page@début-de-fenêtre` en UTC et une valeur binaire `Long`. Les bindings de messagerie utilisent le binder `kafka`. La fonction d’agrégation utilise `kstream` avec son propre contexte de configuration. [Fenêtres Kafka Streams](https://kafka.apache.org/39/streams/developer-guide/dsl-api/#hopping-time-windows)

```powershell
docker exec $broker kafka-console-consumer --bootstrap-server kafka-broker:29092 --topic T3 --max-messages 12 --timeout-ms 15000 --property print.key=true --key-deserializer org.apache.kafka.common.serialization.StringDeserializer --value-deserializer org.apache.kafka.common.serialization.LongDeserializer
```

![Compteurs Long lus et décodés sur le topic T3](docs/img/07-kafka-streams-t3.png)

`GET /analytics` interroge `page-count` avec `InteractiveQueryService` chaque seconde. Le flux SSE transmet la dernière fenêtre de cinq secondes terminée. Le tableau de bord ajoute un point par seconde et affiche jusqu’à une minute d’historique.

![Graphique Chart.js alimenté par les événements SSE en direct](docs/img/08-graphique-temps-reel.png)

Le JAR compilé avec `mvn clean package` a démarré sur le broker Docker. La console a décodé douze mises à jour sur `T3` et Chromium a observé onze points successifs du graphique avec des compteurs qui évoluent.

## Comment lancer le projet

Depuis la racine du dépôt, lancer Docker puis compiler et démarrer Spring Boot. La commande `mvn clean package` produit le JAR exécutable.

```powershell
docker compose -f 2-kafka-docker/docker-compose.yml up -d --wait
Set-Location 3-spring-cloud-streams
mvn clean package
java -jar target/page-analytics-1.0.0.jar
```

Ouvrir [le tableau de bord](http://localhost:8080/index.html). Le supplier alimente automatiquement le graphique. Dans un second terminal, tester la publication REST et observer quelques mises à jour SSE.

```powershell
curl.exe -fsS 'http://localhost:8080/publish?name=P1&topic=T1'
curl.exe -N --max-time 6 'http://localhost:8080/analytics'
```

La seconde commande interrompt la lecture au bout de six secondes. Pour terminer, arrêter Spring Boot avec `Ctrl+C` et exécuter la commande suivante depuis la racine du dépôt.

```powershell
docker compose -f 2-kafka-docker/docker-compose.yml down
```
