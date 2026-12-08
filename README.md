# TP — Kafka et Spring Cloud Stream

## Introduction

Ce TP met en place une architecture pilotée par les événements autour de consultations de pages. Un Producer publie des événements dans les topics d'un broker Kafka et un Consumer les reçoit de manière asynchrone. Kafka conserve les flux d'événements ; Kafka Streams permet ensuite de les filtrer et de les compter en continu.

Le projet reprend l'organisation et les fonctionnalités du [dépôt de référence](https://github.com/zouharidyaeerrahmane/kafka-spring-cloud-stream), dans une seule application Spring Boot. Le package racine est adapté en `ma.enset.kafkaspringcloudstream`.

Ressources fournies : [cours EDA](https://www.youtube.com/watch?v=6O5dQi3l-hU), [partie pratique](https://www.youtube.com/watch?v=8uY7JE_X_Fw) et [Kafka avec Docker](https://developer.confluent.io/quickstart/kafka-docker/). Les transcriptions vidéo n'étaient pas accessibles automatiquement ; l'analyse complète du code du dépôt a servi de référence pour la réalisation.

## 1. Installation et test de Kafka

### Installation et démarrage local

Kafka `3.3.1` a été téléchargé depuis l'[archive Apache](https://archive.apache.org/dist/kafka/3.3.1/kafka_2.13-3.3.1.tgz), hors du dépôt, et son empreinte SHA-512 a été comparée à celle publiée par Apache. Cette version conserve le fonctionnement avec ZooKeeper. Le broker local a été exécuté avec le JDK 17 installé sur Windows.

Le répertoire Kafka a été associé temporairement au lecteur `K:` avec `subst`, pour éviter la limite de longueur des commandes Windows. Les répertoires de données sont dans le dossier temporaire du TP, pas dans Git.

Pour réutiliser cette installation locale et recréer le lecteur si nécessaire :

```powershell
subst K: "$env:LOCALAPPDATA\Temp\opencode\kafka-tp\kafka_2.13-3.3.1"
```

```powershell
$env:JAVA_HOME="$env:USERPROFILE\.jdks\openjdk-17.0.2"
$env:Path="$env:JAVA_HOME\bin;$env:Path"
Set-Location K:\
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
```

ZooKeeper écoute bien sur le port `2181`.

![Démarrage local de ZooKeeper](assets/01-zookeeper-local.png)

Dans un deuxième terminal :

```powershell
$env:JAVA_HOME="$env:USERPROFILE\.jdks\openjdk-17.0.2"
$env:Path="$env:JAVA_HOME\bin;$env:Path"
$env:KAFKA_HEAP_OPTS='-Xms512M -Xmx512M'
Set-Location K:\
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

Définir `KAFKA_HEAP_OPTS` évite l'appel à `wmic`, absent de Windows 11 récent. Le journal confirme `Kafka version: 3.3.1` et `[KafkaServer id=0] started` ; le port `9092` est ouvert.

![Démarrage local du broker](assets/02-kafka-server-local.png)

### Test Producer et Consumer sur R2

Le topic a été créé avec une partition et un facteur de réplication de 1 :

```powershell
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic R2 --partitions 1 --replication-factor 1
.\bin\windows\kafka-console-producer.bat --bootstrap-server localhost:9092 --topic R2
```

Un autre terminal reçoit les messages :

```powershell
.\bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic R2 --from-beginning --max-messages 3
```

Résultat obtenu : `Bonjour Kafka`, `Architecture evenementielle` et `Test local R2` sont reçus à l'identique. Les deux consoles se terminent avec le code 0. Les instances locales ont ensuite été arrêtées et les ports `2181` et `9092` libérés avant le passage à Docker.

![Envoi local des trois messages](assets/03-console-producer-local.png)

![Réception locale des trois messages](assets/04-console-consumer-local.png)

## 2. Kafka avec Docker

Le fichier `compose.yml` conserve les deux services de la référence :

| Service | Image | Accès |
|---|---|---|
| `zookeeper` | `confluentinc/cp-zookeeper:7.3.0` | `localhost:2181` |
| `broker` | `confluentinc/cp-kafka:7.3.0` | `localhost:9092` depuis Windows |

Le listener `broker:29092` est réservé aux clients du réseau Docker ; il n'est pas publié sur Windows. Les listeners, les variables d'environnement et les facteurs de réplication sont ceux du dépôt de référence. ZooKeeper n'est pas remplacé par KRaft.

### Test des conteneurs et du topic R2

Docker Desktop a été démarré et les commandes `docker --version`, `docker compose version` et `docker info` ont été vérifiées. `docker compose config --quiet` valide la configuration.

```powershell
docker compose up -d
docker compose ps
docker exec broker kafka-topics --bootstrap-server broker:29092 --create --topic R2 --partitions 1 --replication-factor 1
```

Résultat obtenu : les deux conteneurs sont démarrés et `R2` possède un leader, une partition et une réplique.

Au tout premier démarrage, le broker a quitté avec un timeout de connexion pendant l'initialisation de ZooKeeper. Après vérification des journaux, `docker start broker` l'a relancé correctement. Aucun changement du Compose n'a été nécessaire.

![Conteneurs et topic Docker](assets/05-docker-containers.png)

Les deux consoles utilisent le listener interne, et non `localhost:9092` dans le conteneur :

```powershell
docker exec -i broker kafka-console-producer --bootstrap-server broker:29092 --topic R2
docker exec broker kafka-console-consumer --bootstrap-server broker:29092 --topic R2 --from-beginning --max-messages 3 --timeout-ms 60000
```

Résultat obtenu : `Bonjour Kafka Docker`, `ZooKeeper et broker` et `Test Docker R2` sont reçus à l'identique, avec un code de sortie 0.

![Producer Docker](assets/06-docker-producer.png)

![Consumer Docker](assets/07-docker-consumer.png)

## 3. Architecture et structure du projet

```text
src/main/java/ma/enset/kafkaspringcloudstream/
  KafkaSpringCloudStreamApplication.java
  events/PageEvent.java
  handlers/PageEventHandler.java
  controllers/PageEventController.java
src/main/resources/
  application.properties
  static/index.html
```

- `PageEvent` est un record contenant uniquement `name`, `user`, `date` et `duration`.
- `PageEventHandler` regroupe le Consumer, le Supplier et le traitement Kafka Streams.
- `PageEventController` expose `/publish` et `/analytics`.
- `index.html` affiche les résultats sans framework frontend.

```text
/publish ----> T1 ----> pageEventConsumer ----> console Spring Boot
         \---> T2 ----> console Kafka

pageEventSupplier ----> T3 ----> kStream ----> T7
                                  |
                             count-store
                                  |
                             /analytics (SSE)
                                  |
                             index.html
```

### Versions et dépendances

| Élément | Version retenue |
|---|---|
| Java de l'application | 21 |
| Spring Boot | 4.0.8 |
| Spring Cloud | 2025.1.3 |
| Spring Cloud Stream | 5.0.3 |
| Clients Kafka et Kafka Streams | 4.1.2 |
| Maven Wrapper / Maven | 3.3.4 / 3.10.0 |

Le dépôt de référence indique Spring Boot `4.1.1`. Le BOM Spring Cloud `2025.1.3` est aligné sur Spring Boot `4.0.8` : cette version compatible est utilisée ici, sans désactiver le contrôle de compatibilité. Lombok et les binders de test inutilisés ne sont pas ajoutés. Le test de chargement du contexte fourni par la structure de référence est conservé, sans tests unitaires supplémentaires.

## 4. Kafka Producer

`StreamBridge` publie un `PageEvent` dans le topic reçu par le paramètre `topic` :

```text
GET /publish?name=P1&topic=T2
```

L'utilisateur vaut `U1` ou `U2`, la date est la date courante et la durée est générée par `10 + new Random().nextInt(1000)`, comme dans la référence. L'API retourne l'événement en JSON.

### Test de publication REST et de réception Kafka

La requête a été exécutée avec `Invoke-RestMethod` :

```powershell
Invoke-RestMethod 'http://localhost:8080/publish?name=P1&topic=T2'
docker exec broker kafka-console-consumer --bootstrap-server broker:29092 --topic T2 --from-beginning --max-messages 1 --timeout-ms 60000
```

Résultat obtenu : l'API retourne la page `P1`, l'utilisateur `U2` et la durée `721`. Les quatre champs, y compris la date, ont été comparés avec ceux du message Kafka : ils sont identiques.

![Réponses JSON des publications](assets/09-rest-producer.png)

![Même événement reçu sur T2](assets/10-kafka-consumer-t2.png)

## 5. Kafka Consumer

Le bean `pageEventConsumer` est un `Consumer<PageEvent>` lié à `T1`. Il affiche les événements entre deux lignes d'étoiles dans la console Spring Boot.

```properties
spring.cloud.stream.bindings.pageEventConsumer-in-0.destination=T1
```

### Test de consommation Spring

```powershell
Invoke-RestMethod 'http://localhost:8080/publish?name=P1&topic=T1'
```

Résultat obtenu : le `PageEvent` de page `P1`, utilisateur `U2` et durée `79` apparaît dans la console de l'application, comme dans la seconde réponse JSON de la capture précédente.

![Événement T1 reçu dans Spring Boot](assets/11-spring-consumer-t1.png)

## 6. Kafka Supplier

Le bean `pageEventSupplier` génère sans appel REST une page `P1` ou `P2`, un utilisateur `U1` ou `U2`, la date courante et une durée comprise entre 10 et 10009, avec la même génération aléatoire que la référence. Les événements sont destinés à `T3`.

```properties
spring.cloud.stream.bindings.pageEventSupplier-out-0.destination=T3
spring.cloud.stream.bindings.pageEventSupplier-out-0.producer.poller.fixed-delay=200
```

### Test de génération automatique

```powershell
docker exec broker kafka-console-consumer --bootstrap-server broker:29092 --topic T3 --max-messages 12 --timeout-ms 30000 --property print.timestamp=true
```

Résultat obtenu : 12 événements valides sont reçus sans publication REST. L'intervalle moyen mesuré entre leurs horodatages Kafka est de 207 ms ; la temporisation configurée est de 200 ms, à laquelle s'ajoute le temps d'exécution.

![Événements automatiques sur T3](assets/12-supplier-t3.png)

## 7. Data Analytics avec Kafka Streams

Le bean `kStream` lit `T3`, filtre les événements dont `duration > 100`, prend le nom de page comme clé et compte les événements par page dans des fenêtres fixes de cinq secondes, sans délai de grâce. Le résultat est matérialisé dans `count-store`, puis publié dans `T7`.

Le pipeline conserve l'enchaînement `filter`, `map`, `groupByKey`, `windowedBy`, `count(Materialized.as("count-store"))`, `toStream`, puis la récupération du nom de page comme clé. Les commits Kafka Streams sont configurés à 1000 ms.

Le State Store est placé sous `${java.io.tmpdir}/opencode/kafka-tp/streams`, hors du dépôt. Les itérateurs des requêtes sont fermés après lecture. Ce sont les seules adaptations de gestion des fichiers locaux et des ressources ; le traitement reste celui de la référence.

### Test du filtre, du comptage et du State Store

Pour vérifier exactement le résultat, le Supplier a été temporairement exclu par un argument de lancement, sans modifier la configuration du projet. Six événements ont été publiés dans `T3` :

| Page | Durées envoyées | Nombre attendu après filtrage |
|---|---|---|
| `P1` | 100, 101, 400 | 2 |
| `P2` | 0, 100, 500 | 1 |

Les horodatages Kafka des six messages ont confirmé leur présence dans une même fenêtre de cinq secondes. Le Consumer de `T7` utilise `--property print.key=true` et `--property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer`, car les valeurs sont des `Long` sérialisés nativement.

Résultat obtenu : `P1 2` et `P2 1` sur `T7`, puis `data:{"P1":2,"P2":1}` dans le flux `/analytics`. Le filtre strict, les compteurs et la lecture du State Store sont donc cohérents. L'application a ensuite été relancée normalement avec les trois fonctions actives.

![Comptage Kafka Streams et lecture de count-store](assets/13-kafka-streams-t7.png)

## 8. Visualisation en temps réel

L'endpoint `/analytics` consulte `count-store` chaque seconde avec `InteractiveQueryService` et envoie une map de compteurs en Server-Sent Events. La page HTML utilise `EventSource` et Smoothie Charts `1.34.0`, avec `P1` en vert et `P2` en rouge dans un canvas de 600 × 400 pixels, comme la référence. Aucun WebSocket ni framework frontend n'est utilisé.

### Test du flux SSE

```powershell
curl.exe -i -N --max-time 6 http://localhost:8080/analytics
```

Résultat obtenu : HTTP 200, type `text/event-stream` et cinq messages JSON reçus pendant la lecture. Une map vide peut apparaître au changement de fenêtre, avant la disponibilité de ses premiers résultats. La commande est volontairement arrêtée après six secondes ; le code curl 28 correspond ici à cette limite de lecture, pas à un échec du serveur.

![Flux SSE réel](assets/14-analytics-sse.png)

### Test des courbes dans le navigateur

La page `http://localhost:8080/index.html` a été ouverte dans Chrome. Le test a observé 30 événements SSE, avec un intervalle moyen de 1000 ms, vérifié la variation des deux séries, les couleurs et la taille du canvas. Aucune erreur JavaScript n'a été relevée.

Résultat obtenu : les deux courbes évoluent automatiquement. Les deux captures suivantes ont été prises à des instants différents, sans modification des données affichées.

![Courbes P1 verte et P2 rouge](assets/15-realtime-charts.png)

![Évolution des courbes quelques secondes plus tard](assets/16-realtime-charts-detail.png)

La bibliothèque Smoothie Charts est chargée depuis le CDN de la référence ; une connexion Internet est nécessaire lors du chargement de la page.

## 9. Instructions d'exécution

Depuis la racine du projet, dans PowerShell, sélectionner le JDK 21 installé :

```powershell
$env:JAVA_HOME="$env:USERPROFILE\.jdks\ms-21.0.12.1"
$env:Path="$env:JAVA_HOME\bin;$env:Path"
```

Arrêter les anciennes instances locales de Kafka et ZooKeeper avant de lancer Docker. Pour éviter de démarrer le broker avant la disponibilité de ZooKeeper, cette séquence a été vérifiée :

```powershell
docker compose up -d zookeeper
docker exec zookeeper cub zk-ready zookeeper:2181 30
docker compose up -d
docker compose ps
```

Compiler et exécuter le test de contexte, puis lancer l'application :

```powershell
.\mvnw.cmd -B clean verify
.\mvnw.cmd -B spring-boot:run
```

### Test de compilation finale

Résultat obtenu avec `.\mvnw.cmd -B clean verify` : `BUILD SUCCESS`, un test exécuté, aucune erreur ni échec. Le JAR exécutable est généré dans `target/kafka-spring-cloud-stream-0.0.1-SNAPSHOT.jar`.

![Vérification finale Maven Wrapper](assets/17-maven-verify.png)

Ne pas exécuter le test de contexte en même temps qu'une autre instance complète de l'application : les deux utiliseraient le même dossier de State Store. Pour arrêter l'application, utiliser `Ctrl+C` dans son terminal ; `docker compose stop` permet ensuite d'arrêter les deux services sans supprimer leurs données.

### Test du démarrage Spring Boot

Le lancement par Maven Wrapper a ouvert le port `8080` et initialisé les bindings Kafka. Attendre que Kafka Streams soit à l'état `RUNNING` avant de consulter le State Store.

![Démarrage et vérification de Spring Boot](assets/08-spring-boot-start.png)

Les URL de test sont :

- Producer : http://localhost:8080/publish?name=P1&topic=T2
- Consumer Spring : http://localhost:8080/publish?name=P1&topic=T1
- Flux SSE : http://localhost:8080/analytics
- Courbes : http://localhost:8080/index.html

Pour observer directement le traitement en continu :

```powershell
docker exec broker kafka-console-consumer --bootstrap-server broker:29092 --topic T7 --max-messages 12 --timeout-ms 30000 --property print.key=true --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
```

## Conclusion

Le TP relie la publication, la consommation et le traitement d'événements dans une seule application. Les échanges Kafka, le comptage par fenêtre, la lecture du State Store et les courbes en temps réel ont été vérifiés avec de véritables exécutions.
