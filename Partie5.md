# Partie 5 — Pipeline Spark Structured Streaming

## 1. Objectif

Cette partie met en place un pipeline de traitement continu avec Kafka,
Spark Structured Streaming, MinIO et Delta Lake. Les données sont
nettoyées, enrichies, agrégées puis stockées dans une couche Silver et
une couche Gold.

## 2. Architecture et sorties

- Source Kafka : topic `orders`.
- Traitement : Spark Structured Streaming.
- Stockage objet : MinIO (`s3a://lake`).
- Silver commandes : `s3a://lake/silver/orders_clean/` au format
  Parquet, partitionné par `city` et `date`.
- Gold KPI ville : `s3a://lake/gold/kpi_city_10min/` au format Delta.
- KPI annulations : `s3a://lake/silver/kpi_cancellation_10min/`.
- KPI sessions livreurs : `s3a://lake/silver/kpi_courier_sessions/`.

Les checkpoints `_v2` sont conservés séparément des données :

- `s3a://lake/silver/checkpoints/orders_clean_v2/`
- `s3a://lake/gold/checkpoints/kpi_city_10min_v2/`
- `s3a://lake/silver/checkpoints/kpi_cancellation_10min_v2/`
- `s3a://lake/silver/checkpoints/kpi_courier_sessions_v2/`

## 3. Nettoyage, déduplication et watermark

Le pipeline applique la déduplication sur la combinaison `order_id` et
`status`, avec un watermark pour borner l'état conservé par Spark et
gérer les événements tardifs.

Contrôle batch réalisé avant le test de reprise :

- Lignes Silver : **31 748**.
- Doublons sur `(order_id, status)` : **0**.

Ce résultat confirme l'absence de doublons selon cette clé dans le
snapshot Silver mesuré avant la reprise.

## 4. Jointure statique et enrichissement

Le flux des commandes est enrichi par une jointure avec les données
statiques des restaurants. Le pipeline calcule également
`distance_band`, utilisé pour catégoriser la distance.

La présence de fichiers Parquet Silver partitionnés par ville et date a
été vérifiée dans MinIO. Des fichiers supplémentaires datés du
`2026-12-12` sont visibles après le redémarrage du pipeline.

## 5. KPIs en streaming

Trois types d'agrégations sont implémentés :

1. **Tumbling window** : agrégation par ville sur des fenêtres de 10
   minutes, avec nombre de commandes et revenu.
2. **Sliding window** : fenêtre de 10 minutes avec un déclenchement
   toutes les 5 minutes pour calculer le taux d'annulation.
3. **Session window** : regroupement de l'activité par `courier_id`,
   avec une session séparée après 5 minutes d'inactivité.

Les quatre requêtes actives observées dans Spark UI sont :

| Requête | État observé | Dernier batch observé |
|---|---|---:|
| `silver_orders` | RUNNING | 17 |
| `gold_kpi_city_10min` | RUNNING | 10 |
| `kpi_cancellation` | RUNNING | 16 |
| `kpi_courier_sessions` | RUNNING | 17 |

## 6. Gold Delta : lecture batch et historique

La table Gold Delta a été relue avec Spark en mode batch.

Résultats vérifiés précédemment :

- Nombre de lignes Gold lors de la lecture batch : **15**.
- Historique Delta consulté avec `DeltaTable.forPath(...).history()`.
- Versions visibles : **0 à 8**.
- Les opérations affichées étaient des `STREAMING UPDATE` en mode Append.

Le comptage Gold de 15 correspond au snapshot consulté avant le test de
reprise ; ce n'est pas présenté comme le nombre final après reprise.

## 7. Test d'interruption et reprise depuis checkpoint

### 7.1 Situation avant l'interruption

Le dernier fichier de checkpoint consulté était `offsets/15`, contenant :

```json
{"orders":{"2":10980,"1":10930,"0":10658}}
```

Offsets Kafka observés au même moment :

```text
orders:0:10658
orders:1:10930
orders:2:10980
```

### 7.2 Production pendant l'arrêt de Spark

Le producteur Kafka a été lancé avec `--rate 20`, puis arrêté
manuellement après environ deux minutes. Pendant que Spark était arrêté,
les offsets Kafka ont évolué :

| Partition | Avant | Pendant/après l'arrêt | Nouveaux offsets |
|---:|---:|---:|---:|
| 0 | 10 658 | 11 915 | 1 257 |
| 1 | 10 930 | 12 132 | 1 202 |
| 2 | 10 980 | 12 325 | 1 345 |
| **Total** | **32 568** | **36 372** | **3 804** |

Le checkpoint `offsets/15` est resté inchangé pendant l'arrêt, ce qui
confirme que Spark n'avait pas encore validé ces nouveaux offsets.

### 7.3 Après redémarrage

Après redémarrage du pipeline, de nouveaux fichiers de checkpoint
`offsets/16` et `offsets/17` sont apparus.

Le contenu de `offsets/17` est :

```json
{"orders":{"2":12325,"1":12132,"0":11915}}
```

Ces offsets correspondent exactement aux offsets Kafka observés :

```text
orders:0:11915
orders:1:12132
orders:2:12325
```

Cela constitue une preuve de reprise du traitement à partir du
checkpoint et de rattrapage des offsets Kafka accumulés pendant
l'interruption.

La Spark UI a ensuite confirmé que les quatre requêtes étaient de
nouveau en état `RUNNING`.

**Limite de la vérification :** le comptage batch de Silver après
reprise n'a pas pu être terminé, car le cluster avait ses quatre cœurs
utilisés par l'application streaming. Le dernier comptage disponible
reste donc le snapshot avant reprise (31 748 lignes, 0 doublon). La
reprise des offsets est vérifiée, mais un nouveau comptage final des
lignes après reprise n'est pas revendiqué dans ce rapport.

## 8. Kafka consumer groups et interprétation

La commande de liste des groupes Kafka n'a retourné aucun groupe
classique à décrire dans cette configuration. Spark Structured Streaming
suit sa progression au moyen de ses propres fichiers de checkpoint,
plutôt qu'en s'appuyant sur un groupe de consommateurs Kafka classique
pour valider ces offsets.

Pour cette raison, la comparaison pertinente dans ce test est celle
entre :

- les offsets du topic Kafka ;
- les offsets enregistrés dans le checkpoint Spark.

Les deux correspondent après reprise. Il ne faut pas inventer un
résultat `kafka-consumer-groups --describe` lorsqu'aucun groupe n'est
présent.

## 9. Exactly-once et limite du sink Console

La garantie *Exactly-Once* repose sur plusieurs mécanismes complémentaires :

- **Source rejouable (Kafka) :** Kafka conserve les événements dans le
  topic. Si Spark s'arrête, les données non encore traitées restent
  disponibles et peuvent être relues à partir des offsets nécessaires.
- **Checkpoint Spark :** Spark enregistre les offsets Kafka et l'état
  du traitement dans les répertoires de checkpoint. Après un
  redémarrage, il reprend à partir de la progression sauvegardée,
  plutôt que de recommencer arbitrairement depuis le début.
- **Sink transactionnel (Delta Lake) :** pour la sortie Gold, Delta
  Lake utilise un journal transactionnel qui enregistre les commits.
  Associé au checkpoint Structured Streaming, ce mécanisme permet de
  valider les micro-batches de manière cohérente et d'éviter de
  réappliquer un commit déjà enregistré lors d'une reprise.

Dans ce projet, la sortie Gold est écrite au format Delta. La garantie
Exactly-Once dépend donc de l'utilisation correcte du checkpoint et du
sink transactionnel. Pour les autres sorties, la garantie dépend
également des propriétés du sink utilisé et de sa compatibilité avec
les reprises.

**Pourquoi le sink Console ne garantit-il pas l'Exactly-Once ?**

Le sink Console affiche les résultats dans le terminal, mais ne les
enregistre pas dans un stockage transactionnel durable. Il ne possède
pas de mécanisme permettant d'identifier durablement les lignes déjà
affichées. Si un micro-batch est rejoué après un redémarrage, les mêmes
résultats peuvent donc apparaître une deuxième fois dans la console.

**Conclusion :** Kafka fournit une source rejouable, le checkpoint
permet à Spark de retrouver sa progression et Delta Lake apporte une
écriture transactionnelle pour la sortie Gold. Le sink Console reste
adapté au débogage et à la démonstration, mais pas à une garantie
Exactly-Once durable.

## 10. Conclusion

La chaîne de streaming a été exécutée avec Kafka, Spark Structured
Streaming, MinIO, Parquet et Delta Lake. Les quatre requêtes de
streaming ont été observées en état `RUNNING`. La couche Silver est
partitionnée par ville et date, et la couche Gold Delta a été lue en
batch avec consultation de son historique.

Le test de reprise est concluant au niveau des offsets : pendant l'arrêt
de Spark, Kafka a accumulé **3 804 nouveaux offsets** sur les trois
partitions. Après redémarrage, le checkpoint Spark a avancé jusqu'aux
mêmes offsets que Kafka. Le pipeline a ensuite repris avec ses quatre
requêtes actives.

Le contrôle final du nombre de lignes Silver après reprise reste à
effectuer si des ressources Spark sont disponibles. Les chiffres de
31 748 lignes et 0 doublon sont ceux mesurés avant la reprise.
  

note important ajouter pour grou.sh:
Pour vérifier la commande kafka-consumer-groups.sh --describe, un groupe Kafka indépendant nommé preuve-partie5 a été utilisé. La commande affiche les offsets des trois partitions du topic orders. Le lag est égal à 0 pour chaque partition. Ce groupe est uniquement destiné à la démonstration et ne correspond pas au groupe utilisé par Spark Structured Streaming, qui gère sa progression à travers ses propres checkpoints.  