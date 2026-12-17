# Pedali.ma - Rapport complet

Écosystème Big Data 2 - 5e année EMSI - 2026-2027<br/>CHROROU Mohamed · NAOURI Aymane<br/>Livraison unique : batch, temps réel et graphes.

### Un système analytique au service de l'exploitation

Pedali.ma est une entreprise fictive de vélos et trottinettes en libre-service à Casablanca, Rabat, Marrakech et Tanger. Le projet transforme les événements de trajet en indicateurs utiles : volume, chiffre d'affaires, durée, annulations, pannes et déséquilibre des stations. Le système opérationnel Spring Boot/PostgreSQL appartient au contexte métier ; la preuve de concept réalisée commence au producteur Python simulant ces événements. Elle évite de solliciter la base transactionnelle pour chaque analyse.


Collecter | Traiter | Conserver et restituer
Producteur JSON → Kafka KRaft, topic trips, 3 partitions | Spark Standalone : Master + 2 Workers ; RDD, SQL, Streaming, GraphFrames/GraphX | Bronze JSON / Silver Parquet / Gold Delta et Parquet ; stockage S3 compatible ; tableau de bord


### Rôles et positionnement de Spark

Le Driver, lancé depuis Jupyter, crée la SparkSession et construit les plans. Le SparkContext coordonne les RDD, les jobs et les échanges avec le cluster. Le Master, gestionnaire de cluster, alloue des executors aux deux Workers. Les Executors exécutent les tâches et conservent leurs blocs et états. Chaque application est bornée à deux cœurs pour rendre les mesures reproductibles sur cette machine.

Par rapport au modèle MapReduce, Spark réduit les écritures intermédiaires sur disque, utiles ici pour réutiliser les trajets dans plusieurs calculs. Son DAG et ses API de streaming évitent aussi l'enchaînement de jobs batch distincts pour chaque micro-lot ou itération PageRank. Ces avantages ne dispensent pas de mesurer les shuffles et le coût de l'état.

![Figure 1. Spark Master observé sur le PC : deux Workers ALIVE.](../screenshots/01_spark_master.png)

Figure 1. Spark Master observé sur le PC : deux Workers ALIVE. - extrait de 01_spark_master.png

### Un corpus synthétique reproductible

Le générateur utilise la graine 42. L'historique contient 50 000 événements ; le référentiel comporte 400 stations, soit 100 par ville. Les identifiants numériques de station vont de 1 à 400. Les coordonnées et quartiers sont synthétiques : ils servent à illustrer les analyses et ne décrivent pas le réseau réel d'un opérateur marocain. Le fichier source conserve une ligne JSON par événement.


Entité | Champs et types principaux
Trajet / événement | trip_id, user_id, vehicle_id, vehicle_type, start_station, end_station, city, status : string ; event_time : timestamp
Mesures de trajet | duration_s, battery_pct : integer ; distance_km, price_mad : double
Station | id, name, city, district, zone_type : string ; capacity : integer ; lat, lon : double ; vertex_id : long


### Sémantique et contrôles de qualité

Les statuts sont RESERVED, UNLOCKED, ENDED, CANCELLED et FAULT_REPORTED. Durée, destination, distance et prix ne sont renseignés que pour ENDED ; battery_pct est nul pour BIKE. Les schémas StructType évitent l'inférence et stabilisent les types entre batch et streaming. La clé de dédoublonnage du flux est (trip_id, status), ce qui préserve les changements d'état d'un même trajet.

La préparation batch ne retient que les trajets terminés avec durée et prix non négatifs. Elle produit 37 290 lignes ENDED. Le batch RDD et le batch SQL conservent la même multiplicité source afin de comparer exactement leurs agrégations. L'analyse de graphes élimine ensuite les doublons de clé avant de construire les arêtes. Une jointure semi sur les deux extrémités élimine les arêtes orphelines.

### Scénarios injectés pour éprouver les analyses

Le flux Kafka ajoute environ 5 % d'événements datés de 15 minutes plus tôt et environ 2 % de publications doubles. Des séquences dirigées S-CAS-001 → S-CAS-002 font apparaître une station qui se vide ; S-MAR-001 → S-MAR-002 → S-MAR-003 → S-MAR-001 matérialise une boucle touristique. Les flux résidentiel/affaires changent de sens selon l'heure. Le véhicule V-FAULT-001 accumule des signalements de panne.

Ces scénarios fournissent une vérité connue pour vérifier la chaîne, sans constituer une validation statistique sur une flotte réelle. Le flux utilise une horloge événementielle accélérée de 6 secondes par événement, indépendante du temps de publication : fermer des fenêtres de dix minutes reste ainsi observable pendant la démonstration.

### Stockage objet

Le stockage est assuré par l'image pgsty/silo, fork communautaire compatible S3 de MinIO, car le registre historique MinIO n'était plus accessible sans authentification. Les traitements de cette démonstration écrivent d'abord dans le volume partagé lake/ ; les résultats sont ensuite copiés dans le bucket lake. Cette mise en œuvre ne doit pas être confondue avec un sink Spark s3a direct.

![Figure 2. Console S3 après la campagne principale : 2 429 objets.](../screenshots/20_live_lake_layers.png)

Figure 2. Console S3 après la campagne principale : 2 429 objets. - extrait de 20_live_lake_layers.png

### Traçabilité des expérimentations

Les sorties sont enregistrées dans evidence/ : résultats JSON, plans EXPLAIN, journaux console, progression des requêtes, offsets et historiques Delta. Les captures PNG proviennent des interfaces réellement ouvertes sur la machine ; les rapports citent leurs fichiers, sans remplacer une preuve d'exécution par un schéma illustratif.

### Des transformations paresseuses aux actions

sc.textFile() lit les lignes, map(json.loads) les parse et filter retient ENDED. Le chiffre d'affaires est obtenu par map((city, price_mad)) puis reduceByKey. Pour les durées, la valeur (somme, nombre) permet de calculer la moyenne par ville/type en un seul reduceByKey. Le top 5 est extrait par takeOrdered sur les comptages des départs.


Ville | CA RDD = SQL (MAD)
Casablanca | 177 870,29
Marrakech | 256 510,80
Rabat | 133 716,11
Tanger | 133 550,77



Ville | BIKE (s) | EBIKE (s) | SCOOTER (s)
Casablanca | 1 914,3 | 1 888,0 | 1 874,2
Marrakech | 1 886,0 | 1 924,8 | 1 915,2
Rabat | 1 875,6 | 1 884,7 | 1 882,8
Tanger | 1 903,7 | 1 901,6 | 1 900,7


Le CA RDD a été calculé en 4,191 s, et l'ensemble des actions en 5,879 s. Les trois premiers départs sont S-MAR-003 (2 097), S-MAR-002 (2 079) et S-CAS-001 (2 076). Ces valeurs reflètent les scénarios injectés, et non une popularité observée dans une ville réelle.

![Figure 3. Job RDD dans Spark History : DAG. Stages et shuffle dans le PNG complet.](../screenshots/03_rdd_dag_stages.png)

Figure 3. Job RDD dans Spark History : DAG. Stages et shuffle dans le PNG complet. - extrait de 03_rdd_dag_stages.png

### Shuffle, lineage et tolérance aux pannes

map, filter, reduceByKey et mapValues sont des transformations ; collect, count et takeOrdered déclenchent l'exécution. Le DAG du calcul de CA comporte deux stages : la redistribution par ville franchit une frontière de shuffle. La capture du job 0 montre 430 octets de shuffle pour environ 15,3 Mio lus. Le combiner local de reduceByKey réduit les volumes transférés lorsque les clés se répètent.

toDebugString expose HadoopRDD, les transformations intermédiaires et ShuffledRDD. Si une partition d'executor est perdue, Spark peut la recalculer à partir de cette lignée et des données sources. Cette propriété ne remplace ni la persistance durable de la source ni les checkpoints d'un traitement avec état.

### Schémas, jointure et restitution structurée

Les deux sources sont lues avec des schémas explicites. Une vue temporaire trips permet de comparer groupBy/agg et SELECT city, SUM(price_mad). Les deux API produisent exactement les quatre CA de la page précédente. Les trajets sont enrichis sur la station de départ : nom, quartier, type de zone et capacité. Le résultat nettoyé est écrit en Parquet, partitionné par city ; les KPI de zone sont exportés séparément.

Le référentiel de 400 lignes est diffusé explicitement. Le plan physique affiche BroadcastHashJoin : chaque executor joint les trajets à une petite table locale, ce qui évite de redistribuer les deux sources. Le plan logique décrit la requête ; Catalyst simplifie les projections et filtres dans le plan optimisé ; le plan physique précise les opérateurs exécutés.


Mesure observée, une exécution | Durée
CA RDD | 4,191 s
CA DataFrame | 4,447 s
CA SQL | 0,956 s
trip_band : UDF Python | 1,697 s
trip_band : when / otherwise | 0,671 s


![Figure 4. EXPLAIN réel : jointure diffusée et opérateurs physiques.](../screenshots/05_sql_physical_plan.png)

Figure 4. EXPLAIN réel : jointure diffusée et opérateurs physiques. - extrait de 05_sql_physical_plan.png

### Pourquoi privilégier les expressions natives ?

trip_band renvoie court pour d &lt; 600 s, moyen pour 600 ≤ d ≤ 1 800 s et long au-delà. Les deux versions donnent 4 560 courts, 13 005 moyens et 19 725 longs. L'UDF traverse la frontière JVM/Python ; when/otherwise reste une expression visible par Catalyst et bénéficie de la génération de code. L'expression native est ici plus rapide ; le ratio n'est pas une garantie universelle.

Un RDD expose des objets et des fonctions arbitraires ; Catalyst ne peut pas optimiser leur logique interne. Un DataFrame expose un schéma et des expressions relationnelles. Le Dataset typé, disponible en Scala/Java, ajoute des encodeurs et des contrôles de compilation ; PySpark ne propose pas l'équivalent typé. Tungsten optimise la représentation mémoire et l'exécution. Les mesures ci-dessus sont des essais uniques, sensibles au démarrage JVM, au cache et à l'ordre des requêtes ; elles ne constituent pas un benchmark contrôlé.

### Source → transformations → sinks

Kafka conserve les événements sur trois partitions du topic trips. Spark lit value, partition, offset et timestamp ; from_json convertit value vers le schéma métier. Le flux est une table non bornée : chaque micro-batch ajoute des lignes, applique les transformations et met à jour les sorties. La Bronze conserve le JSON brut ainsi que les métadonnées Kafka pour permettre l'audit et le rejeu.

La vérification utilise AvailableNow et maxOffsetsPerTrigger=150 : un arriéré réel est traité en plusieurs micro-batches bornés. Le même script possède un mode continu de démonstration avec processingTime='10 seconds'. Cette option signifie micro-batch périodique ; elle ne désigne pas le moteur Continuous Processing. Celui-ci offre un ensemble d'opérations plus restreint et n'est pas adapté ici aux agrégations avec état.

![Figure 5. Sink console : plusieurs micro-batches issus de Kafka.](../screenshots/07_console_microbatches.png)

Figure 5. Sink console : plusieurs micro-batches issus de Kafka. - extrait de 07_console_microbatches.png


Mode | Sens et usage
append | Uniquement les nouvelles lignes ; résultats de fenêtres lorsque le watermark permet leur fermeture.
update | Lignes modifiées depuis le dernier déclenchement ; le sink doit pouvoir appliquer ces mises à jour.
complete | Toute la table agrégée à chaque lot ; utilisé pour le comptage console ville/statut.


### Le retard se juge par rapport au watermark

Le watermark est fixé à dix minutes sur event_time. Il représente une borne dérivée du maximum événementiel déjà observé, pas l'heure du PC. Un événement vieux de quinze minutes n'est donc pas systématiquement rejeté dès son arrivée : si le maximum n'a pas assez avancé, il reste admissible. La première phase du test illustre ce cas.

L'événement T-LATE-PROOF daté du 15 novembre à 00 h est ensuite injecté après un watermark dépassant 01 h 29. Les compteurs de la Silver totalisent 68 duplications et 6 rejets par watermark : 3 470 = 3 396 + 68 + 6. La Bronze reste exhaustive et permet un retraitement batch des événements exclus.

### Nettoyer et enrichir le flux

La Silver valide l'identifiant, l'horodatage, la ville et le statut. withWatermark('event_time','10 minutes') est combiné à dropDuplicates(['trip_id','status']). Une jointure stream-static diffusée apporte quartier, zone et capacité. trip_band est calculé pour ENDED ; les autres statuts conservent une valeur nulle. Le sink Parquet est partitionné par city et date, avec un checkpoint propre.


Agrégation Gold | Définition et décision visée
Tumbling, 10 minutes | Par ville : nombre de trajets ENDED, somme price_mad, moyenne duration_s ; suivre activité et revenu.
Sliding, 10 / 5 minutes | Par ville : FAULT_REPORTED / événements et CANCELLED / événements ; détecter une dégradation d'exploitation.
Session, inactivité 5 minutes | Par user_id : début, fin, durée et nombre d'événements/ENDED ; distinguer trajets enchaînés et simples changements d'état.


Les opérateurs avec état sont séparés : la Gold lit la Silver durable afin d'éviter une chaîne complexe dédoublonnage puis agrégation dans une seule requête. Le temps événementiel gouverne les trois fenêtres. Les taux de panne et d'annulation sont rapportés à tous les événements, conformément à la définition retenue ; ce ne sont pas des probabilités par trajet unique.

![Figure 6. DESCRIBE HISTORY de la véritable table Delta Gold.](../screenshots/09_delta_history.png)

Figure 6. DESCRIBE HISTORY de la véritable table Delta Gold. - extrait de 09_delta_history.png

### Transactions et limites de l'exactly-once

La tumbling est écrite au format Delta dans lake/gold/kpi_city_10min. Son journal _delta_log enregistre les commits et rend la table relisible en batch. La cohérence de bout en bout suppose une source rejouable, des checkpoints conservant offsets et état, et un sink transactionnel ou idempotent. Réutiliser le même checkpoint permet de reprendre la requête à la frontière de micro-batch enregistrée.

Le sink console sert à observer, sans transaction garantissant qu'un affichage ne sera jamais répété. Un foreachBatch avec des effets externes exige aussi une logique d'idempotence. Enfin, un échec entre plusieurs sinks ne constitue pas une transaction atomique commune : chaque sortie dispose de sa progression propre.

### Un test d'arrêt et de reprise reproductible

Une première phase a publié 1 020 messages : 1 000 clés métier et 20 duplications. Avant l'arrêt, les fichiers contiennent 1 020 lignes Bronze et 1 000 lignes Silver. Le contenu du checkpoint est enregistré dans restart_before.json. Les requêtes sont ensuite arrêtées ; le producteur poursuit la publication pendant deux minutes à 20 événements par seconde. Le redémarrage réutilise les mêmes répertoires de checkpoints.


Contrôle observé | Valeur finale
Messages Bronze conservés | 3 470
Événements Silver acceptés | 3 396
Clés Silver dupliquées | 0
Fenêtres Gold tumbling / sliding | 130 / 263
Sessions closes | 3 094


![Figure 7. kafka-consumer-groups.sh --describe : offsets et lag du groupe d'audit.](../screenshots/08_kafka_consumer_groups.png)

Figure 7. kafka-consumer-groups.sh --describe : offsets et lag du groupe d'audit. - extrait de 08_kafka_consumer_groups.png

### Comparer les offsets sans confondre leurs usages

Le dossier checkpoints/.../offsets conserve les bornes lues par Spark pour chaque partition ; les commits de micro-batch indiquent lesquelles ont été validées. Kafka consumer-groups affiche, lui, les offsets engagés par un groupe Kafka classique. Structured Streaming ne s'appuie pas sur l'auto-commit du groupe pour restaurer sa progression : le checkpoint est son autorité.

Le groupe pedali-audit est un consommateur séparé. Ses offsets finaux (1 195, 1 134, 1 141) concordent avec le checkpoint Spark et totalisent 3 470 messages ; son lag nul ne prouve pas à lui seul l'exactly-once. La preuve croise ces bornes, les comptages, zéro clé Silver dupliquée et le rejeu explicite. Les 6 rejets tardifs restent en Bronze. dropDuplicates sans event_time dans la clé conserve ici son état ; la croissance mémoire reste à surveiller.

### Débit, latence et arrêt brutal en mode continu

Un second essai, en mode continu (déclenchement de 10 s, producteur à 20 événements/s), a interrompu Spark pendant 40 secondes alors que le producteur continuait. Après la reprise, Bronze contient 6 457 messages, sans offset manquant ni répété, et Silver exactement les 6 330 clés distinctes de Bronze. L'arrêt final a coupé un micro-batch Silver en cours : il a été rejoué intégralement.

Un micro-batch d'environ 202 événements prend 3,6 s (médiane). Au rattrapage, un lot de 1 250 événements est traité à 114 événements/s. La latence médiane entre Kafka et le fichier Bronze est de 7,8 s, dominée par l'intervalle de déclenchement. Ce sont les mesures d'un seul PC, pas une étude de capacité.

### Construire un graphe cohérent à partir de la Silver

Chaque station est un sommet id, city, zone_type, capacity, lat, lon, vertex_id. Une arête src → dst agrège le nombre de trajets, la durée moyenne et la distance moyenne. La variable period vaut matin avant 11 h, journée de 11 à 17 h et soir après 17 h. Les identifiants Long du référentiel sont uniques ; on évite un hash, qui pourrait produire des collisions.


Ville | Sommets | Arêtes dirigées
Tanger | 100 | 4 737
Marrakech | 100 | 4 973
Rabat | 100 | 4 789
Casablanca | 100 | 4 978


Le graphe analysé comporte 400 sommets et 19 477 arêtes. Les 0 arêtes orphelines détectées sont exclues ; 290 trajets départ=arrivée sont analysés à part. Les tables vertices, edges et edges_period sont exportées en Parquet afin que GraphFrames et GraphX travaillent sur exactement le même réseau.

### GraphFrames : rechercher des structures explicites

GraphFrame(vertices, edges) exige les colonnes id, src, dst. find('(a)-[e1]→(b); (b)-[e2]→(a)') recherche les allers-retours ; un motif à trois arêtes recherche les cycles A → B → C → A. Les comparaisons d'identifiants évitent les permutations symétriques du même motif. Pour limiter l'explosion combinatoire, les motifs sont recherchés sur les corridors d'au moins cinq trajets.

Le calcul retrouve 4 allers-retours et 1 cycles de trois stations sur ce sous-graphe. La boucle touristique précise de Marrakech est retrouvée. Un motif sur des arêtes agrégées démontre des connexions réciproques, mais ne prouve pas qu'un même usager a réalisé toute la boucle.

![Figure 8. Motifs GraphFrames : allers-retours et boucle touristique observés.](../screenshots/12_graph_motifs.png)

Figure 8. Motifs GraphFrames : allers-retours et boucle touristique observés. - extrait de 12_graph_motifs.png

### Comparer GraphX et GraphFrames

GraphX construit Graph(verticesRDD, edgesRDD) à partir des mêmes Parquet. degrees compte les arêtes adjacentes ; connectedComponents détecte les sous-réseaux en ignorant l'orientation ; ShortestPaths calcule des distances vers des stations de référence sur le graphe orienté. PageRank est exécuté avec une probabilité de réinitialisation de 0,15 et dix itérations dans les deux API.

La comparaison observe 0 différence(s) de degré ; l'écart maximal de PageRank normalisé vaut 8.674e-19. Les deux API retrouvent quatre composantes. Le PageRank est structurel, non pondéré ; les poids de trajet interviennent dans les soldes et corridors, pas dans les probabilités de transition.

![Figure 9. Résultats GraphX et comparaison : mêmes données, dix itérations.](../screenshots/13_graphx_summary.png)

Figure 9. Résultats GraphX et comparaison : mêmes données, dix itérations. - extrait de 13_graphx_summary.png

### Passer des flux aux décisions de flotte

Les degrés pondérés sont arrivées = Σ poids entrants et départs = Σ poids sortants. Le solde net = arrivées - départs est calculé par station et période. Un ratio solde/capacité ≤ -0,5 déclenche REAPPROVISIONNER ; un ratio ≥ 0,5 déclenche DELESTER. Ces seuils expriment un signal de tension, à compléter par les stocks réellement présents et les réservations.


S-CAS-001 | Arrivées | Départs | Solde / capacité
journee | 16 | 520 | -20,16
matin | 30 | 951 | -36,84
soir | 21 | 605 | -23,36


Les propositions de camion rapprochent, dans une même ville et période, une station excédentaire d'une station déficitaire, en utilisant une distance géographique estimée. Le nombre proposé est borné par le déficit, l'excédent restant et la capacité de la cible. 70 propositions sont exportées. Cette heuristique ne résout pas un problème complet de tournées avec capacité des camions ou circulation.

La centralité reflète l'attractivité et le rôle de correspondance dans le graphe observé ; elle ne mesure ni la demande non satisfaite ni l'accessibilité sociale. Une station vide peut être centrale. La carte fournie dimensionne les sommets selon le PageRank normalisé et les arêtes selon le volume ; seules les 35 liaisons les plus fréquentées sont dessinées pour rester lisibles.

### Restituer les indicateurs à l'exploitant

Le tableau de bord (Streamlit, port 8502) lit directement la table Delta Gold et les Parquet validés par Spark, sans occuper le cluster. Il propose trois vues : exploitation par ville, station et type de véhicule ; suivi du flux en direct ; réseau et rééquilibrage. Le véhicule défaillant injecté, V-FAULT-001, ressort en tête des véhicules à contrôler.

![Figure 10. Vue Exploitation pendant le flux continu.](../screenshots/21_dashboard_exploitation.png)

Figure 10. Vue Exploitation pendant le flux continu. - extrait de 21_dashboard_exploitation.png

### Rejouer la preuve de concept

Lancer Docker Desktop puis docker compose up -d dans le dossier Pedali. Le README fournit les commandes des six parties et l'installation des connecteurs. Les versions effectivement utilisées sont Spark 3.5.0, Scala 2.12 et Java 17 ; le driver Jupyter et les workers doivent partager exactement la même version de Spark et le chemin /opt/pedali. Les anciens tags de conteneurs avaient provoqué une incompatibilité sérialisée ; elle a été corrigée avant les mesures.

### Portée et améliorations

Les six volets relient collecte, traitements distribués, état temporel et analyse de réseau. Les résultats mettent en évidence les scénarios injectés et montrent comment prioriser les réapprovisionnements. Ils restent ceux d'une preuve de concept synthétique locale : Kafka n'a qu'un broker, les checkpoints sont locaux, et la copie vers S3 n'est pas une transaction commune aux différentes couches.

Une exploitation réelle exige des volumes persistants pour Kafka et les checkpoints, plusieurs brokers, des accès protégés, une supervision de la fraîcheur, des tests de panne d'executor et de broker, une ingestion contractuelle depuis l'API et des données de stock. Les seuils doivent être validés avec l'équipe métier ; une optimisation de tournées remplacerait l'heuristique géographique.

### Références et pièces de vérification

Sujet fourni : « Projet Écosystème Big Data 2 / Pedali », année 2026-2027. Références techniques : documentation Apache Spark 3.5 (RDD, SQL, Structured Streaming et GraphX), Delta Lake (transactions et historique), GraphFrames (motifs et PageRank). Les nombres de ce rapport proviennent des sorties enregistrées dans evidence/ ; les captures associées permettent de remonter à l'application et aux commandes exécutées.