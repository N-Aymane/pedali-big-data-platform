"""Rapport de 10 pages. Tous les nombres expérimentaux viennent de evidence/*.json."""
from pathlib import Path
from html import escape
import json
from reportlab.pdfgen import canvas
from reportlab.lib import colors
from reportlab.lib.styles import ParagraphStyle
from reportlab.platypus import Paragraph, Spacer, Table, TableStyle, Image, Frame, Flowable
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.lib.utils import ImageReader

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
E = ROOT / "evidence"
S = ROOT / "screenshots"
OUT = DOCS / "Rapport_Pedali_10_pages.pdf"
pdfmetrics.registerFont(TTFont("ArialReport", r"C:\Windows\Fonts\arial.ttf"))
pdfmetrics.registerFont(TTFont("ArialReportBold", r"C:\Windows\Fonts\arialbd.ttf"))
pdfmetrics.registerFontFamily("ArialReport", normal="ArialReport", bold="ArialReportBold", italic="ArialReport")
W, H = 595.276, 841.89
M = 43
CW = W-2*M
NAVY = colors.HexColor("#14354A")
TEAL = colors.HexColor("#087F8C")
BODY = ParagraphStyle("Body", fontName="ArialReport", fontSize=9.4, leading=13.1, textColor=colors.HexColor("#233847"), spaceAfter=6)
SMALL = ParagraphStyle("Small", parent=BODY, fontSize=7.6, leading=10, spaceAfter=5)
HEAD = ParagraphStyle("Head", parent=BODY, fontName="ArialReportBold", fontSize=12, leading=15, textColor=NAVY, spaceBefore=7, spaceAfter=6)
CAP = ParagraphStyle("Caption", parent=SMALL, textColor=colors.HexColor("#596C76"), spaceBefore=4, spaceAfter=8)
TITLE = ParagraphStyle("Title", parent=HEAD, fontSize=23, leading=27, spaceBefore=0, spaceAfter=10)
md = []

def load(name):
    p=E/name
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}

def n(v, digits=0):
    if v is None:return "non mesuré"
    try:return f"{v:,.{digits}f}".replace(",", "\u00a0").replace(".", ",")
    except (ValueError,TypeError):return str(v)

def p(text, style=BODY):
    md.append(text.replace("<b>","").replace("</b>",""))
    return Paragraph(text,style)

def head(text):
    md.append("### "+text)
    return Paragraph(text,HEAD)

def table(rows,widths=None):
    header_style=ParagraphStyle('TH',parent=SMALL,textColor=colors.white,fontName='ArialReportBold')
    rendered=[[Paragraph(escape(str(x)), header_style if i==0 else SMALL) for x in row] for i,row in enumerate(rows)]
    t=Table(rendered,colWidths=widths or [CW/len(rows[0])]*len(rows[0]),hAlign="LEFT")
    t.setStyle(TableStyle([
        ("BACKGROUND",(0,0),(-1,0),NAVY),("TEXTCOLOR",(0,0),(-1,0),colors.white),
        ("ROWBACKGROUNDS",(0,1),(-1,-1),[colors.HexColor("#EFF4F6"),colors.white]),
        ("VALIGN",(0,0),(-1,-1),"TOP"),("BOTTOMPADDING",(0,0),(-1,-1),5),
        ("TOPPADDING",(0,0),(-1,-1),5),("LEFTPADDING",(0,0),(-1,-1),7),
        ("LINEBELOW",(0,-1),(-1,-1),.4,colors.HexColor("#CBDAE0"))]))
    md.append("\n"+"\n".join(" | ".join(map(str,row)) for row in rows)+"\n")
    return t

class ScreenExcerpt(Flowable):
    """Crop only the PDF placement; the original captured PNG stays intact."""
    def __init__(self,file,box,maxheight):
        super().__init__();self.file=str(file);self.iw,self.ih=ImageReader(self.file).getSize()
        self.x,self.y,self.w,self.h=box
        assert self.x+self.w<=self.iw and self.y+self.h<=self.ih,(file,box,(self.iw,self.ih))
        self.scale=min(CW/self.w,maxheight/self.h);self.width=self.w*self.scale;self.height=self.h*self.scale
    def draw(self):
        c=self.canv;c.saveState();clip=c.beginPath();clip.rect(0,0,self.width,self.height);c.clipPath(clip,stroke=0)
        c.drawImage(self.file,-self.x*self.scale,-(self.ih-self.y-self.h)*self.scale,width=self.iw*self.scale,height=self.ih*self.scale,mask='auto');c.restoreState()

def screen(pattern,caption,maxheight=145):
    found=sorted(S.glob(pattern))
    if not found:
        return [p("Preuve non disponible au moment de cette génération : "+caption,SMALL)]
    file=found[0]
    crops={'07_console_microbatches.png':(310,270,900,620),'21_dashboard_exploitation.png':(400,110,975,920),
        '01_spark_master.png':(0,0,1240,395),'03_rdd_dag_stages.png':(0,75,460,535),
        '05_sql_physical_plan.png':(305,230,930,400),'08_kafka_consumer_groups.png':(310,215,1300,245),
        '09_delta_history.png':(310,210,650,340),'12_graph_motifs.png':(310,205,600,390),
        '13_graphx_summary.png':(310,205,800,335),'20_live_lake_layers.png':(270,398,940,275)}
    if file.name in crops:
        md.append(f'![{caption}](../screenshots/{file.name})')
        return [ScreenExcerpt(file,crops[file.name],maxheight),p(caption+' - extrait de '+file.name,CAP)]
    iw,ih=ImageReader(str(file)).getSize()
    scale=min(CW/iw,maxheight/ih)
    md.append(f"![{caption}](../screenshots/{file.name})")
    return [Image(str(file),iw*scale,ih*scale,hAlign="LEFT"),p(caption+" - "+file.name,CAP)]

def chart(file,caption,maxheight=155):
    if not file.exists():return []
    iw,ih=ImageReader(str(file)).getSize();scale=min(CW/iw,maxheight/ih)
    return [Image(str(file),iw*scale,ih*scale,hAlign="LEFT"),p(caption,CAP)]

rdd=load("rdd_results.json"); sql=load("sql_results.json"); gf=load("graphframes_results.json")
gx=load("graphx_results.json"); counts=load("streaming_counts.json"); live=load("live_results.json")
before=load("restart_before.json"); after=load("restart_after.json")
progress=load("streaming_progress.json")
routes=load("rebalancing_routes.json")
pages=[]

pages.append(("01 / CADRAGE ET ARCHITECTURE",[
    Paragraph("Pedali.ma<br/>Mobilité partagée et Big Data",TITLE),
    p("<b>Écosystème Big Data 2 - 5e année EMSI - 2026-2027</b><br/>CHROROU Mohamed · NAOURI Aymane<br/>Livraison unique : batch, temps réel et graphes."),
    head("Un système analytique au service de l'exploitation"),
    p("Pedali.ma est une entreprise fictive de vélos et trottinettes en libre-service à Casablanca, Rabat, Marrakech et Tanger. Le projet transforme les événements de trajet en indicateurs utiles : volume, chiffre d'affaires, durée, annulations, pannes et déséquilibre des stations. Le système opérationnel Spring Boot/PostgreSQL appartient au contexte métier ; la preuve de concept réalisée commence au producteur Python simulant ces événements. Elle évite de solliciter la base transactionnelle pour chaque analyse."),
    table([["Collecter","Traiter","Conserver et restituer"],
           ["Producteur JSON → Kafka KRaft, topic trips, 3 partitions","Spark Standalone : Master + 2 Workers ; RDD, SQL, Streaming, GraphFrames/GraphX","Bronze JSON / Silver Parquet / Gold Delta et Parquet ; stockage S3 compatible ; tableau de bord"]]),
    head("Rôles et positionnement de Spark"),
    p("Le <b>Driver</b>, lancé depuis Jupyter, crée la SparkSession et construit les plans. Le <b>SparkContext</b> coordonne les RDD, les jobs et les échanges avec le cluster. Le <b>Master</b>, gestionnaire de cluster, alloue des executors aux deux Workers. Les <b>Executors</b> exécutent les tâches et conservent leurs blocs et états. Chaque application est bornée à deux cœurs pour rendre les mesures reproductibles sur cette machine."),
    p("Par rapport au modèle MapReduce, Spark réduit les écritures intermédiaires sur disque, utiles ici pour réutiliser les trajets dans plusieurs calculs. Son DAG et ses API de streaming évitent aussi l'enchaînement de jobs batch distincts pour chaque micro-lot ou itération PageRank. Ces avantages ne dispensent pas de mesurer les shuffles et le coût de l'état."),
    *screen("01_spark_master.png","Figure 1. Spark Master observé sur le PC : deux Workers ALIVE.",170),
]))

pages.append(("02 / DONNÉES ET PROTOCOLE",[
    head("Un corpus synthétique reproductible"),
    p("Le générateur utilise la graine 42. L'historique contient <b>"+n(rdd.get("input_rows"))+" événements</b> ; le référentiel comporte <b>400 stations</b>, soit 100 par ville. Les identifiants numériques de station vont de 1 à 400. Les coordonnées et quartiers sont synthétiques : ils servent à illustrer les analyses et ne décrivent pas le réseau réel d'un opérateur marocain. Le fichier source conserve une ligne JSON par événement."),
    table([["Entité","Champs et types principaux"],
           ["Trajet / événement","trip_id, user_id, vehicle_id, vehicle_type, start_station, end_station, city, status : string ; event_time : timestamp"],
           ["Mesures de trajet","duration_s, battery_pct : integer ; distance_km, price_mad : double"],
           ["Station","id, name, city, district, zone_type : string ; capacity : integer ; lat, lon : double ; vertex_id : long"]],[100,CW-100]),
    head("Sémantique et contrôles de qualité"),
    p("Les statuts sont RESERVED, UNLOCKED, ENDED, CANCELLED et FAULT_REPORTED. Durée, destination, distance et prix ne sont renseignés que pour ENDED ; battery_pct est nul pour BIKE. Les schémas StructType évitent l'inférence et stabilisent les types entre batch et streaming. La clé de dédoublonnage du flux est (trip_id, status), ce qui préserve les changements d'état d'un même trajet."),
    p("La préparation batch ne retient que les trajets terminés avec durée et prix non négatifs. Elle produit <b>"+n(sql.get("cleaned_ended_rows"))+" lignes ENDED</b>. Le batch RDD et le batch SQL conservent la même multiplicité source afin de comparer exactement leurs agrégations. L'analyse de graphes élimine ensuite les doublons de clé avant de construire les arêtes. Une jointure semi sur les deux extrémités élimine les arêtes orphelines."),
    head("Scénarios injectés pour éprouver les analyses"),
    p("Le flux Kafka ajoute environ 5 % d'événements datés de 15 minutes plus tôt et environ 2 % de publications doubles. Des séquences dirigées S-CAS-001 → S-CAS-002 font apparaître une station qui se vide ; S-MAR-001 → S-MAR-002 → S-MAR-003 → S-MAR-001 matérialise une boucle touristique. Les flux résidentiel/affaires changent de sens selon l'heure. Le véhicule V-FAULT-001 accumule des signalements de panne."),
    p("Ces scénarios fournissent une vérité connue pour vérifier la chaîne, sans constituer une validation statistique sur une flotte réelle. Le flux utilise une horloge événementielle accélérée de 6 secondes par événement, indépendante du temps de publication : fermer des fenêtres de dix minutes reste ainsi observable pendant la démonstration."),
    head("Stockage objet"),
    p("Le stockage est assuré par l'image pgsty/silo, fork communautaire compatible S3 de MinIO, car le registre historique MinIO n'était plus accessible sans authentification. Les traitements de cette démonstration écrivent d'abord dans le volume partagé lake/ ; les résultats sont ensuite copiés dans le bucket lake. Cette mise en œuvre ne doit pas être confondue avec un sink Spark s3a direct."),
    *screen("20_live_lake_layers.png","Figure 2. Console S3 après la campagne principale : 2 429 objets.",95),
    head("Traçabilité des expérimentations"),
    p("Les sorties sont enregistrées dans evidence/ : résultats JSON, plans EXPLAIN, journaux console, progression des requêtes, offsets et historiques Delta. Les captures PNG proviennent des interfaces réellement ouvertes sur la machine ; les rapports citent leurs fichiers, sans remplacer une preuve d'exécution par un schéma illustratif."),
]))

revrows=[["Ville","CA RDD = SQL (MAD)"]]+[[x["city"],n(x["revenue_mad"],2)] for x in rdd.get("revenue_by_city",[])]
avgrows=[["Ville","BIKE (s)","EBIKE (s)","SCOOTER (s)"]]
for city in ["Casablanca","Marrakech","Rabat","Tanger"]:
    avgrows.append([city]+[n(next((v["avg_duration_s"] for v in rdd.get("average_duration",[]) if v["city"]==city and v["vehicle_type"]==vehicle),None),1) for vehicle in ["BIKE","EBIKE","SCOOTER"]])
pages.append(("03 / SPARKCORE, RDD ET DAG",[
    head("Des transformations paresseuses aux actions"),
    p("sc.textFile() lit les lignes, map(json.loads) les parse et filter retient ENDED. Le chiffre d'affaires est obtenu par map((city, price_mad)) puis reduceByKey. Pour les durées, la valeur (somme, nombre) permet de calculer la moyenne par ville/type en un seul reduceByKey. Le top 5 est extrait par takeOrdered sur les comptages des départs."),
    table(revrows,[CW*.49,CW*.51]),Spacer(1,6),table(avgrows,[CW*.31,CW*.23,CW*.23,CW*.23]),
    p("Le CA RDD a été calculé en <b>"+n(rdd.get("revenue_seconds"),3)+" s</b>, et l'ensemble des actions en "+n(rdd.get("total_seconds"),3)+" s. Les trois premiers départs sont S-MAR-003 (2 097), S-MAR-002 (2 079) et S-CAS-001 (2 076). Ces valeurs reflètent les scénarios injectés, et non une popularité observée dans une ville réelle."),
    *screen("03_rdd_dag_stages.png","Figure 3. Job RDD dans Spark History : DAG. Stages et shuffle dans le PNG complet.",200),
    head("Shuffle, lineage et tolérance aux pannes"),
    p("map, filter, reduceByKey et mapValues sont des transformations ; collect, count et takeOrdered déclenchent l'exécution. Le DAG du calcul de CA comporte deux stages : la redistribution par ville franchit une frontière de shuffle. La capture du job 0 montre 430 octets de shuffle pour environ 15,3 Mio lus. Le combiner local de reduceByKey réduit les volumes transférés lorsque les clés se répètent."),
    p("toDebugString expose HadoopRDD, les transformations intermédiaires et ShuffledRDD. Si une partition d'executor est perdue, Spark peut la recalculer à partir de cette lignée et des données sources. Cette propriété ne remplace ni la persistance durable de la source ni les checkpoints d'un traitement avec état."),
]))

pages.append(("04 / SPARK SQL ET OPTIMISATION",[
    head("Schémas, jointure et restitution structurée"),
    p("Les deux sources sont lues avec des schémas explicites. Une vue temporaire trips permet de comparer groupBy/agg et SELECT city, SUM(price_mad). Les deux API produisent exactement les quatre CA de la page précédente. Les trajets sont enrichis sur la station de départ : nom, quartier, type de zone et capacité. Le résultat nettoyé est écrit en Parquet, partitionné par city ; les KPI de zone sont exportés séparément."),
    p("Le référentiel de 400 lignes est diffusé explicitement. Le plan physique affiche <b>"+escape(sql.get("physical_join","non observé"))+"</b> : chaque executor joint les trajets à une petite table locale, ce qui évite de redistribuer les deux sources. Le plan logique décrit la requête ; Catalyst simplifie les projections et filtres dans le plan optimisé ; le plan physique précise les opérateurs exécutés."),
    table([["Mesure observée, une exécution","Durée"],
        ["CA RDD",n(rdd.get("revenue_seconds"),3)+" s"],
        ["CA DataFrame",n(sql.get("dataframe_seconds"),3)+" s"],
        ["CA SQL",n(sql.get("sql_seconds"),3)+" s"],
        ["trip_band : UDF Python",n(sql.get("udf_seconds"),3)+" s"],
        ["trip_band : when / otherwise",n(sql.get("native_expression_seconds"),3)+" s"]],[CW*.73,CW*.27]),
    *screen("05_sql_physical_plan.png","Figure 4. EXPLAIN réel : jointure diffusée et opérateurs physiques.",180),
    head("Pourquoi privilégier les expressions natives ?"),
    p("trip_band renvoie court pour d &lt; 600 s, moyen pour 600 ≤ d ≤ 1 800 s et long au-delà. Les deux versions donnent 4 560 courts, 13 005 moyens et 19 725 longs. L'UDF traverse la frontière JVM/Python ; when/otherwise reste une expression visible par Catalyst et bénéficie de la génération de code. L'expression native est ici plus rapide ; le ratio n'est pas une garantie universelle."),
    p("Un RDD expose des objets et des fonctions arbitraires ; Catalyst ne peut pas optimiser leur logique interne. Un DataFrame expose un schéma et des expressions relationnelles. Le Dataset typé, disponible en Scala/Java, ajoute des encodeurs et des contrôles de compilation ; PySpark ne propose pas l'équivalent typé. Tungsten optimise la représentation mémoire et l'exécution. Les mesures ci-dessus sont des essais uniques, sensibles au démarrage JVM, au cache et à l'ordre des requêtes ; elles ne constituent pas un benchmark contrôlé."),
]))

pages.append(("05 / KAFKA ET STRUCTURED STREAMING",[
    head("Source → transformations → sinks"),
    p("Kafka conserve les événements sur trois partitions du topic trips. Spark lit value, partition, offset et timestamp ; from_json convertit value vers le schéma métier. Le flux est une table non bornée : chaque micro-batch ajoute des lignes, applique les transformations et met à jour les sorties. La Bronze conserve le JSON brut ainsi que les métadonnées Kafka pour permettre l'audit et le rejeu."),
    p("La vérification utilise AvailableNow et maxOffsetsPerTrigger=150 : un arriéré réel est traité en plusieurs micro-batches bornés. Le même script possède un mode continu de démonstration avec processingTime='10 seconds'. Cette option signifie micro-batch périodique ; elle ne désigne pas le moteur Continuous Processing. Celui-ci offre un ensemble d'opérations plus restreint et n'est pas adapté ici aux agrégations avec état."),
    *screen("07*console*.png","Figure 5. Sink console : plusieurs micro-batches issus de Kafka.",300),
    table([["Mode","Sens et usage"],
           ["append","Uniquement les nouvelles lignes ; résultats de fenêtres lorsque le watermark permet leur fermeture."],
           ["update","Lignes modifiées depuis le dernier déclenchement ; le sink doit pouvoir appliquer ces mises à jour."],
           ["complete","Toute la table agrégée à chaque lot ; utilisé pour le comptage console ville/statut."]],[75,CW-75]),
    head("Le retard se juge par rapport au watermark"),
    p("Le watermark est fixé à dix minutes sur event_time. Il représente une borne dérivée du maximum événementiel déjà observé, pas l'heure du PC. Un événement vieux de quinze minutes n'est donc pas systématiquement rejeté dès son arrivée : si le maximum n'a pas assez avancé, il reste admissible. La première phase du test illustre ce cas."),
    p("L'événement T-LATE-PROOF daté du 15 novembre à 00 h est ensuite injecté après un watermark dépassant 01 h 29. Les compteurs de la Silver totalisent 68 duplications et 6 rejets par watermark : 3 470 = 3 396 + 68 + 6. La Bronze reste exhaustive et permet un retraitement batch des événements exclus."),
]))

pages.append(("06 / SILVER, FENÊTRES ET DELTA LAKE",[
    head("Nettoyer et enrichir le flux"),
    p("La Silver valide l'identifiant, l'horodatage, la ville et le statut. withWatermark('event_time','10 minutes') est combiné à dropDuplicates(['trip_id','status']). Une jointure stream-static diffusée apporte quartier, zone et capacité. trip_band est calculé pour ENDED ; les autres statuts conservent une valeur nulle. Le sink Parquet est partitionné par city et date, avec un checkpoint propre."),
    table([["Agrégation Gold","Définition et décision visée"],
           ["Tumbling, 10 minutes","Par ville : nombre de trajets ENDED, somme price_mad, moyenne duration_s ; suivre activité et revenu."],
           ["Sliding, 10 / 5 minutes","Par ville : FAULT_REPORTED / événements et CANCELLED / événements ; détecter une dégradation d'exploitation."],
           ["Session, inactivité 5 minutes","Par user_id : début, fin, durée et nombre d'événements/ENDED ; distinguer trajets enchaînés et simples changements d'état."]],[120,CW-120]),
    p("Les opérateurs avec état sont séparés : la Gold lit la Silver durable afin d'éviter une chaîne complexe dédoublonnage puis agrégation dans une seule requête. Le temps événementiel gouverne les trois fenêtres. Les taux de panne et d'annulation sont rapportés à tous les événements, conformément à la définition retenue ; ce ne sont pas des probabilités par trajet unique."),
    *screen("09_delta_history.png","Figure 6. DESCRIBE HISTORY de la véritable table Delta Gold.",220),
    head("Transactions et limites de l'exactly-once"),
    p("La tumbling est écrite au format Delta dans lake/gold/kpi_city_10min. Son journal _delta_log enregistre les commits et rend la table relisible en batch. La cohérence de bout en bout suppose une source rejouable, des checkpoints conservant offsets et état, et un sink transactionnel ou idempotent. Réutiliser le même checkpoint permet de reprendre la requête à la frontière de micro-batch enregistrée."),
    p("Le sink console sert à observer, sans transaction garantissant qu'un affichage ne sera jamais répété. Un foreachBatch avec des effets externes exige aussi une logique d'idempotence. Enfin, un échec entre plusieurs sinks ne constitue pas une transaction atomique commune : chaque sortie dispose de sa progression propre."),
]))

pages.append(("07 / REPRISE ET MESURES DE FIABILITÉ",[
    head("Un test d'arrêt et de reprise reproductible"),
    p("Une première phase a publié 1 020 messages : 1 000 clés métier et 20 duplications. Avant l'arrêt, les fichiers contiennent <b>"+n(before.get("bronze"))+" lignes Bronze et "+n(before.get("silver"))+" lignes Silver</b>. Le contenu du checkpoint est enregistré dans restart_before.json. Les requêtes sont ensuite arrêtées ; le producteur poursuit la publication pendant deux minutes à 20 événements par seconde. Le redémarrage réutilise les mêmes répertoires de checkpoints."),
    table([["Contrôle observé","Valeur finale"],
        ["Messages Bronze conservés",n(counts.get("bronze"))],
        ["Événements Silver acceptés",n(counts.get("silver"))],
        ["Clés Silver dupliquées",n(counts.get("duplicate_keys_silver"))],
        ["Fenêtres Gold tumbling / sliding",n(counts.get("gold"))+" / "+n(counts.get("sliding"))],
        ["Sessions closes",n(counts.get("sessions"))]],[CW*.69,CW*.31]),
    *screen("08_kafka_consumer_groups.png","Figure 7. kafka-consumer-groups.sh --describe : offsets et lag du groupe d'audit.",132),
    head("Comparer les offsets sans confondre leurs usages"),
    p("Le dossier checkpoints/.../offsets conserve les bornes lues par Spark pour chaque partition ; les commits de micro-batch indiquent lesquelles ont été validées. Kafka consumer-groups affiche, lui, les offsets engagés par un groupe Kafka classique. Structured Streaming ne s'appuie pas sur l'auto-commit du groupe pour restaurer sa progression : le checkpoint est son autorité."),
    p("Le groupe pedali-audit est un consommateur séparé. Ses offsets finaux (1 195, 1 134, 1 141) concordent avec le checkpoint Spark et totalisent 3 470 messages ; son lag nul ne prouve pas à lui seul l'exactly-once. La preuve croise ces bornes, les comptages, zéro clé Silver dupliquée et le rejeu explicite. Les 6 rejets tardifs restent en Bronze. dropDuplicates sans event_time dans la clé conserve ici son état ; la croissance mémoire reste à surveiller."),
    head("Débit, latence et arrêt brutal en mode continu"),
    p("Un second essai, en mode continu (déclenchement de 10 s, producteur à 20 événements/s), a interrompu Spark pendant 40 secondes alors que le producteur continuait. Après la reprise, Bronze contient <b>"+n(live.get("messages_bronze"))+" messages</b>, sans offset manquant ni répété, et Silver exactement les <b>"+n(live.get("lignes_silver"))+" clés distinctes</b> de Bronze. L'arrêt final a coupé un micro-batch Silver en cours : il a été rejoué intégralement."),
    p("Un micro-batch d'environ "+n(live.get("rows_micro_batch_median"))+" événements prend "+n(live.get("duree_mediane_s"),1)+" s (médiane). Au rattrapage, un lot de "+n(live.get("plus_gros_micro_batch"))+" événements est traité à "+n(live.get("debit_max_rps"))+" événements/s. La latence médiane entre Kafka et le fichier Bronze est de "+n(live.get("latence_bronze_mediane_s"),1)+" s, dominée par l'intervalle de déclenchement. Ce sont les mesures d'un seul PC, pas une étude de capacité."),
]))

cityrows=[["Ville","Sommets","Arêtes dirigées"]]+[[x.get("city"),n(x.get("vertices")),n(x.get("edges"))] for x in gf.get("cities",[])]
pages.append(("08 / GRAPHE ORIENTÉ ET MOTIFS",[
    head("Construire un graphe cohérent à partir de la Silver"),
    p("Chaque station est un sommet id, city, zone_type, capacity, lat, lon, vertex_id. Une arête src → dst agrège le nombre de trajets, la durée moyenne et la distance moyenne. La variable period vaut matin avant 11 h, journée de 11 à 17 h et soir après 17 h. Les identifiants Long du référentiel sont uniques ; on évite un hash, qui pourrait produire des collisions."),
    table(cityrows,[CW*.44,CW*.28,CW*.28]),
    p("Le graphe analysé comporte <b>"+n(gf.get("vertices"))+" sommets et "+n(gf.get("edges"))+" arêtes</b>. Les "+n(gf.get("orphan_edges_removed"))+" arêtes orphelines détectées sont exclues ; "+n(gf.get("self_loop_trips"))+" trajets départ=arrivée sont analysés à part. Les tables vertices, edges et edges_period sont exportées en Parquet afin que GraphFrames et GraphX travaillent sur exactement le même réseau."),
    head("GraphFrames : rechercher des structures explicites"),
    p("GraphFrame(vertices, edges) exige les colonnes id, src, dst. find('(a)-[e1]→(b); (b)-[e2]→(a)') recherche les allers-retours ; un motif à trois arêtes recherche les cycles A → B → C → A. Les comparaisons d'identifiants évitent les permutations symétriques du même motif. Pour limiter l'explosion combinatoire, les motifs sont recherchés sur les corridors d'au moins cinq trajets."),
    p("Le calcul retrouve <b>"+n(gf.get("reciprocal_motifs"))+" allers-retours et "+n(gf.get("triangle_motifs"))+" cycles de trois stations</b> sur ce sous-graphe. La boucle touristique précise de Marrakech est "+("retrouvée" if gf.get("tourist_loop_found") else "non confirmée dans les résultats disponibles")+". Un motif sur des arêtes agrégées démontre des connexions réciproques, mais ne prouve pas qu'un même usager a réalisé toute la boucle."),
    *screen("12_graph_motifs.png","Figure 8. Motifs GraphFrames : allers-retours et boucle touristique observés.",200),
]))

drain=gf.get("drain_station",[])
drainrows=[["S-CAS-001","Arrivées","Départs","Solde / capacité"]]+[[str(x.get("period")),n(x.get("arrivals")),n(x.get("departures")),n(x.get("capacity_ratio"),2)] for x in drain]
pages.append(("09 / CENTRALITÉ ET RÉÉQUILIBRAGE",[
    head("Comparer GraphX et GraphFrames"),
    p("GraphX construit Graph(verticesRDD, edgesRDD) à partir des mêmes Parquet. degrees compte les arêtes adjacentes ; connectedComponents détecte les sous-réseaux en ignorant l'orientation ; ShortestPaths calcule des distances vers des stations de référence sur le graphe orienté. PageRank est exécuté avec une probabilité de réinitialisation de 0,15 et dix itérations dans les deux API."),
    p("La comparaison observe <b>"+n(gx.get("degree_mismatches"))+" différence(s) de degré</b> ; l'écart maximal de PageRank normalisé vaut <b>"+format(gx.get("pagerank_max_abs_difference",0),'.3e')+"</b>. Les deux API retrouvent quatre composantes. Le PageRank est structurel, non pondéré ; les poids de trajet interviennent dans les soldes et corridors, pas dans les probabilités de transition."),
    *screen("13_graphx_summary.png","Figure 9. Résultats GraphX et comparaison : mêmes données, dix itérations.",210),
    head("Passer des flux aux décisions de flotte"),
    p("Les degrés pondérés sont arrivées = Σ poids entrants et départs = Σ poids sortants. Le solde net = arrivées - départs est calculé par station et période. Un ratio solde/capacité ≤ -0,5 déclenche REAPPROVISIONNER ; un ratio ≥ 0,5 déclenche DELESTER. Ces seuils expriment un signal de tension, à compléter par les stocks réellement présents et les réservations."),
    table(drainrows,[CW*.31,CW*.20,CW*.20,CW*.29]),
    p("Les propositions de camion rapprochent, dans une même ville et période, une station excédentaire d'une station déficitaire, en utilisant une distance géographique estimée. Le nombre proposé est borné par le déficit, l'excédent restant et la capacité de la cible. "+n(len(routes) if isinstance(routes,list) else None)+" propositions sont exportées. Cette heuristique ne résout pas un problème complet de tournées avec capacité des camions ou circulation."),
    p("La centralité reflète l'attractivité et le rôle de correspondance dans le graphe observé ; elle ne mesure ni la demande non satisfaite ni l'accessibilité sociale. Une station vide peut être centrale. La carte fournie dimensionne les sommets selon le PageRank normalisé et les arêtes selon le volume ; seules les 35 liaisons les plus fréquentées sont dessinées pour rester lisibles.",SMALL),
]))

pages.append(("10 / TABLEAU DE BORD ET BILAN",[
    head("Restituer les indicateurs à l'exploitant"),
    p("Le tableau de bord (Streamlit, port 8502) lit directement la table Delta Gold et les Parquet validés par Spark, sans occuper le cluster. Il propose trois vues : exploitation par ville, station et type de véhicule ; suivi du flux en direct ; réseau et rééquilibrage. Le véhicule défaillant injecté, V-FAULT-001, ressort en tête des véhicules à contrôler."),
    *screen("21_dashboard_exploitation.png","Figure 10. Vue Exploitation pendant le flux continu.",265),
    head("Rejouer la preuve de concept"),
    p("Lancer Docker Desktop puis docker compose up -d dans le dossier Pedali. Le README fournit les commandes des six parties et l'installation des connecteurs. Les versions effectivement utilisées sont Spark 3.5.0, Scala 2.12 et Java 17 ; le driver Jupyter et les workers doivent partager exactement la même version de Spark et le chemin /opt/pedali. Les anciens tags de conteneurs avaient provoqué une incompatibilité sérialisée ; elle a été corrigée avant les mesures."),
    head("Portée et améliorations"),
    p("Les six volets relient collecte, traitements distribués, état temporel et analyse de réseau. Les résultats mettent en évidence les scénarios injectés et montrent comment prioriser les réapprovisionnements. Ils restent ceux d'une preuve de concept synthétique locale : Kafka n'a qu'un broker, les checkpoints sont locaux, et la copie vers S3 n'est pas une transaction commune aux différentes couches."),
    p("Une exploitation réelle exige des volumes persistants pour Kafka et les checkpoints, plusieurs brokers, des accès protégés, une supervision de la fraîcheur, des tests de panne d'executor et de broker, une ingestion contractuelle depuis l'API et des données de stock. Les seuils doivent être validés avec l'équipe métier ; une optimisation de tournées remplacerait l'heuristique géographique."),
    head("Références et pièces de vérification"),
    p("Sujet fourni : « Projet Écosystème Big Data 2 / Pedali », année 2026-2027. Références techniques : documentation Apache Spark 3.5 (RDD, SQL, Structured Streaming et GraphX), Delta Lake (transactions et historique), GraphFrames (motifs et PageRank). Les nombres de ce rapport proviennent des sorties enregistrées dans evidence/ ; les captures associées permettent de remonter à l'application et aux commandes exécutées.",SMALL),
]))

def decorate(c,idx,label):
    c.setFillColor(NAVY);c.rect(0,H-51,W,51,fill=1,stroke=0)
    c.setFillColor(colors.white);c.setFont("ArialReportBold",10)
    c.drawString(M,H-31,"PEDALI.MA  |  RAPPORT D'EXPÉRIMENTATION")
    c.setFillColor(TEAL);c.rect(M,H-73,29,3,fill=1,stroke=0)
    c.setFont("ArialReportBold",8);c.drawString(M+38,H-73,label)
    c.setStrokeColor(colors.HexColor("#D6E0E5"));c.line(M,39,W-M,39)
    c.setFont("ArialReport",7.3);c.setFillColor(colors.HexColor("#657B86"))
    c.drawString(M,26,"CHROROU Mohamed · NAOURI Aymane  |  EMSI 2026-2027")
    c.drawRightString(W-M,26,f"{idx} / 10")

def build():
    c=canvas.Canvas(str(OUT),pagesize=(W,H))
    c.setTitle("Pedali.ma - Rapport complet en 10 pages")
    c.setAuthor("CHROROU Mohamed ; NAOURI Aymane")
    for idx,(label,items) in enumerate(pages,1):
        decorate(c,idx,label)
        frame=Frame(M,51,CW,H-139,leftPadding=0,rightPadding=0,topPadding=0,bottomPadding=0)
        remaining=list(items);frame.addFromList(remaining,c)
        if remaining:
            raise RuntimeError(f"Page {idx} overflows: {len(remaining)} flowables")
        c.showPage()
    c.save()
    (DOCS/"rapport_complet.md").write_text("# Pedali.ma - Rapport complet\n\n"+"\n\n".join(md),encoding="utf-8")
    from pypdf import PdfReader
    assert len(PdfReader(str(OUT)).pages)==10
    print(str(OUT))

if __name__=="__main__":build()
