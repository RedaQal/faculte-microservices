# faculte-microservices

**TP3 : Microservices, Kafka et sécurité OAuth2 / JWT**

**Gestion de Faculté (Étudiant & Filière)**

- Université Abdelmalek Essaadi, Faculté Polydisciplinaire de Larache, Département Informatique
- Master DevOps et Cloud Computing, S3
- Module : Architecture orientée services et APIs, année 2026/2027
- Encadrant : Pr. Mohammed ACHKARI BEGDOURI
- Auteur : Reda QALQOL

Ce projet étend l'exercice 3 du TP1 (Filière / Étudiant) et les mécanismes de sécurité du TP2. Il découpe le domaine en trois microservices Spring Boot, synchronise les données par événements Apache Kafka et sécurise les API avec des JWT signés en RSA (RS256).

## Objectifs

- Distinguer la relation métier 1–N de la séparation technique en deux bases indépendantes.
- Créer deux API CRUD (Filière et Étudiant) avec DTO, mapper, repository et service.
- Publier les événements `CREATED` / `UPDATED` / `DELETED` dans Kafka.
- Construire une projection locale des filières chez Étudiant et l'enrichir dans les réponses REST.
- Développer un service d'authentification (mot de passe haché, JWT RSA, refresh token).
- Valider les JWT côté API avec Spring Security OAuth2 Resource Server, JWKS et contrôle des rôles.
- Tester les statuts HTTP 200 / 201 / 204 / 400 / 401 / 403 / 404 / 409 et les scénarios asynchrones.

## Architecture

```
                  ┌─────────────────────────────┐
                  │  auth-service  :9000        │
                  │  /login /refresh  JWKS      │
                  │  signature RSA + rôles      │
                  └──────────────┬──────────────┘
          JWT signé, vérifié via clé publique (JWKS)
              ┌──────────────────┴───────────────────┐
              ▼                                      ▼
┌───────────────────────┐   publie   ┌─────────┐  consomme  ┌────────────────────────┐
│ filiere-service :8081 │ ─────────► │  Kafka  │ ─────────► │ etudiant-service :8082 │
│ CRUD sécurisé         │            │  :9092  │            │ CRUD sécurisé          │
│ base filiere_db       │            │ topic   │            │ base etudiant_db       │
└───────────────────────┘            │ faculte.│            │ + filieres_snapshot    │
                                     │filieres.│            └────────────────────────┘
                                     │   v1    │
                                     └─────────┘
```

Aucune requête REST n'est faite de Filière vers Étudiant : la synchronisation est asynchrone via Kafka. Il n'y a pas de `@ManyToOne` JPA entre les deux bases. Étudiant stocke `filiereId` et une projection `filieres_snapshot`, alimentée par les événements. `GET /api/etudiants/{id}` renvoie donc une propriété `filiere` (`id`, `code`, `libelle`, `active`).

| Service | Port | Responsabilité | Stockage |
|---|---|---|---|
| `auth-service` | 9000 | Login, refresh, émission RS256, JWKS | Utilisateurs en mémoire (TP) |
| `filiere-service` | 8081 | CRUD Filière, publication Kafka | `filiere_db` |
| `etudiant-service` | 8082 | CRUD Étudiant, écoute Kafka, enrichissement | `etudiant_db` |
| Kafka (KRaft) | 9092 | Journal d'événements asynchrones | Topic `faculte.filieres.v1` |

## Structure du dépôt

```
.
├── auth-service/        # JWT RS256, refresh token, JWKS
├── filiere-service/     # CRUD Filière + producteur Kafka
├── etudiant-service/    # CRUD Étudiant + consommateur Kafka + projection
├── postman/             # collection Postman de recette (T01 à T16 + scénario asynchrone)
└── README.md
```

Chaque service suit la même organisation : `entity`, `dto`, `mapper`, `repository`, `service`, `controller`, `config` (et `event` pour Filière et Étudiant).

## Prérequis

| Composant | Version / configuration |
|---|---|
| JDK | Java 21 (`JAVA_HOME`) |
| Maven | 3.9+ (ou Maven intégré à IntelliJ) |
| Spring Boot | Voir les `pom.xml` (parent `spring-boot-starter-parent`) |
| Apache Kafka | 3.9.1, binaire Windows, mode KRaft |
| MySQL | 8.x, port 3306 |
| springdoc-openapi | 2.8.17 (Swagger UI) |
| Postman | Version récente |
| IntelliJ IDEA | Community ou Ultimate |

## Mise en route

### 1. Kafka (KRaft, Windows)

Extraire `kafka_2.13-3.9.1.tgz` dans `C:\kafka`, puis dans `config/kraft/server.properties` :

```properties
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
advertised.listeners=PLAINTEXT://localhost:9092
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=C:/kafka-data/kraft-logs
```

Formatage du stockage (**une seule fois**), puis démarrage et création du topic :

```bat
cd /d C:\kafka
bin\windows\kafka-storage.bat random-uuid
bin\windows\kafka-storage.bat format -t VOTRE_UUID -c config\kraft\server.properties

bin\windows\kafka-server-start.bat config\kraft\server.properties

bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --if-not-exists --topic faculte.filieres.v1 --partitions 1 --replication-factor 1
bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --describe --topic faculte.filieres.v1
```

> Ne jamais relancer `format` sur un stockage existant. Si le topic a reçu des messages texte de test, le supprimer et le recréer avant de lancer Étudiant (sinon erreurs de désérialisation).

### 2. MySQL

Les `application.yml` utilisent l'utilisateur `faculte` / `faculte123`. Créer les deux bases (les tables sont créées par `ddl-auto: update`) :

```sql
CREATE DATABASE IF NOT EXISTS filiere_db;
CREATE DATABASE IF NOT EXISTS etudiant_db;
CREATE USER IF NOT EXISTS 'faculte'@'localhost' IDENTIFIED BY 'faculte123';
GRANT ALL PRIVILEGES ON filiere_db.*  TO 'faculte'@'localhost';
GRANT ALL PRIVILEGES ON etudiant_db.* TO 'faculte'@'localhost';
FLUSH PRIVILEGES;
```

### 3. Clés RSA du service d'authentification (à faire avant le premier lancement)

Les clés RSA ne sont **pas** dans le dépôt : `auth-service/keys/` est dans le `.gitignore` (une clé privée ne se versionne jamais). Il faut donc les générer en local **avant de démarrer les services**, sinon `auth-service` s'arrête au démarrage (`keys/private.pem` introuvable).

1. Ouvrir `auth-service` dans IntelliJ.
2. Exécuter le `main` de `ma.uae.faculte.auth.util.RsaKeyGenerator`, avec le **Working directory** réglé sur le dossier `auth-service`.
3. Vérifier que `auth-service/keys/private.pem` (commence par `BEGIN PRIVATE KEY`) et `auth-service/keys/public.pem` (`BEGIN PUBLIC KEY`) existent.

Si les fichiers ont été générés ailleurs, les copier dans `auth-service/keys/` : c'est le seul dossier qui les utilise. `filiere-service` et `etudiant-service` n'ont besoin d'aucune clé, ils récupèrent la clé publique via le JWKS exposé par `auth-service`. `auth-service` doit être lancé depuis son propre dossier (`keys/` est lu en chemin relatif).

### 4. Démarrer les services (dans cet ordre, après l'étape 3)

1. `AuthApplication` (port 9000)
2. `FiliereApplication` (port 8081)
3. `EtudiantApplication` (port 8082)

Swagger UI : <http://localhost:8081/swagger-ui/index.html> et <http://localhost:8082/swagger-ui/index.html> (bouton **Authorize** : coller uniquement la valeur de `accessToken`).

## Authentification

Comptes de démonstration (à ne pas réutiliser en production) :

| Utilisateur | Mot de passe | Rôles |
|---|---|---|
| `admin` | `admin123` | `ADMIN`, `USER` |
| `user` | `user123` | `USER` |

```http
POST http://localhost:9000/api/auth/login
Content-Type: application/json

{ "username": "admin", "password": "admin123" }
```

- Access token : 15 min. Refresh token : 7 jours.
- Claims : `sub`, `iss`, `exp`, `aud` (`faculte-api`), `roles`, `type` (`access` ou `refresh`).
- Les API métier n'acceptent que `type = access`. Un refresh token présenté à une API renvoie 401.
- La clé publique est exposée sur `GET http://localhost:9000/.well-known/jwks.json`.

## Politique d'autorisation

| API ou action | Anonyme | USER | ADMIN |
|---|---|---|---|
| `POST /api/auth/login`, `/api/auth/refresh` | Oui | Oui | Oui |
| `GET /.well-known/jwks.json` | Oui | Oui | Oui |
| `GET /api/filieres/{id}` | 401 | Oui | Oui |
| `GET /api/etudiants/{id}` | 401 | Oui | Oui |
| `GET /api/filieres`, `GET /api/etudiants` | 401 | 403 | Oui |
| `POST` / `PUT` / `DELETE` des ressources | 401 | 403 | Oui |

## Événements Kafka

Topic `faculte.filieres.v1`, clé = identifiant de la filière (ordre garanti par filière), valeur = JSON :

```json
{ "type": "CREATED", "id": 1, "code": "DCC", "libelle": "DevOps et Cloud Computing", "occurredAt": "2026-..." }
```

- Filière publie après le commit SQL (`@TransactionalEventListener(phase = AFTER_COMMIT)`).
- Étudiant consomme avec `@KafkaListener` : `CREATED` / `UPDATED` font un upsert dans `filieres_snapshot` (`active = true`), `DELETED` met `active = false` (historique conservé).
- Créer ou modifier un étudiant dont la filière est absente de la projection ou inactive renvoie **409**.

Observer le topic :

```bat
bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic faculte.filieres.v1 --from-beginning
```

## Scénario de recette

1. `POST /api/filieres` (ADMIN) avec `{ "code": "DCC", "libelle": "DevOps et Cloud Computing" }` : 201 et événement `CREATED`.
2. Vérifier `filieres_snapshot` (code `DCC`, `active = true`).
3. `POST /api/etudiants` avec `{ "nom": "EL AMRANI", "prenom": "Ali", "cne": "P123456789", "filiereId": 1 }` : 201.
4. `GET /api/etudiants/1` : réponse enrichie avec l'objet `filiere`.
5. `PUT /api/filieres/1` avec un nouveau libellé : événement `UPDATED`, puis relire l'étudiant.
6. `DELETE /api/filieres/1` : 204 et événement `DELETED`. L'étudiant conserve sa filière avec `active = false`.
7. `POST /api/etudiants` avec la filière supprimée : 409.

Exemple de réponse enrichie :

```json
{
  "id": 1, "nom": "EL AMRANI", "prenom": "Ali", "cne": "P123456789",
  "filiere": { "id": 1, "code": "DCC", "libelle": "DevOps et Cloud Computing", "active": true }
}
```

### Collection Postman

Importer `postman/faculte-microservices.postman_collection.json` dans Postman et démarrer les 3 services. Les URLs sont écrites directement (`http://localhost:9000`, `:8081`, `:8082`). Après les requêtes de login (T01 et T01b), coller les jetons dans les variables de la collection `adminToken`, `userToken` et `refreshToken` (plus `tamperedToken` pour T16), puis exécuter les requêtes dans l'ordre. Elles supposent des bases vides (filière `id = 1`, code `DCC`, CNE `P123456789`).

### Matrice de tests Postman

| N° | Requête / situation | Résultat attendu |
|---|---|---|
| T01 | `POST auth/login`, admin valide | 200, access + refresh |
| T02 | `POST auth/login`, mauvais secret | 401 |
| T03 | `GET filieres/{id}`, sans Authorization | 401 |
| T04 | `GET filieres/{id}`, USER | 200 |
| T05 | `GET filieres` (liste), USER | 403 |
| T06 | `POST filieres`, USER | 403 |
| T07 | `POST filieres`, ADMIN | 201 + événement CREATED |
| T08 | `POST filieres`, code existant | 409 |
| T09 | `GET etudiants/{id}`, USER | 200 + filière imbriquée |
| T10 | `PUT filiere`, ADMIN | 200 + événement UPDATED |
| T11 | `DELETE filiere`, ADMIN | 204 + `active = false` |
| T12 | `POST etudiant`, filière inactive | 409 |
| T13 | `GET /api/etudiants/{id}` inexistant | 404 |
| T14 | API métier avec refresh token | 401 (type interdit) |
| T15 | `POST /api/auth/refresh` valide | 200, nouvelle paire de jetons |
| T16 | API métier avec access token altéré | 401 (signature invalide) |

## Limites connues (contexte TP)

- **Consistance éventuelle** : juste après la création d'une filière, la projection peut ne pas être prête. Attendre ou consulter les logs avant de créer un étudiant.
- **Kafka** : `PLAINTEXT`, une partition et une réplique. Convient uniquement à un poste de TP. En production : TLS, SASL/ACL, réseau contrôlé, traçabilité.
- **JWT** : refresh tokens sans rotation ni révocation, utilisateurs en mémoire. En production : rotation, révocation, persistance, et un vrai Authorization Server (Authorization Code + PKCE).
- **Perte d'événement** : la publication `AFTER_COMMIT` n'offre pas de garantie si Kafka est indisponible. La solution est le Transactional Outbox.

## Pistes d'amélioration

- Recherche des étudiants par filière et pagination.
- Tests de consommation Kafka avec `spring-kafka-test` et `@EmbeddedKafka`.
- Transactional Outbox et dead-letter topic (DLT).
- Version d'événement, `eventId` et déduplication explicite.
- Reconstruction de la projection par rejeu contrôlé des événements.