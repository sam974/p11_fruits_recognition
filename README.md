
### Mission : "Opération Biodiversité - Phase 1"

Objectif : **Reprendre le flambeau de l'ancien alternant et construire un "pipeline" de traitement d'images capable de supporter la charge.**

On se prépare à ce que nos robots envoient des millions de photos de pommes, de poires et de bananes. 
Si tle code ne tourne que sur un ordinateur en local, il va exploser ! L'ojectif est de penser **"Big Data"** dès maintenant.

Logique complète de notre chaîne de traitement :

Big picture:
1. Charger les images (Brique A).
2. Extraire les caractéristiques avec notre mode d'emploi UDF et MobileNet (Brique B).
3. Réduire les dimensions avec l'ACP (Brique C).


Les 3 concepts clés qui seront utilisés :

1.  **Le Stockage (AWS S3) :** Notre entrepôt géant où dorment les images.
2.  **Le Calcul Distribué (Apache Spark) :** Notre armée de petits robots (les "nœuds") qui vont travailler ensemble pour traiter les images.
3.  **La Réduction de Dimension (PCA) :** Notre technique pour "compresser" l'information essentielle de l'image sans garder tout le bruit.


Le  jeu de données **Fruits 360** sera utilisé pour cette phase du projet. 


Les caractéristiques principales de ce jeu de données et les raisons qui font qu'il est particulièrement adapté pour amorcer notre architecture chez "Fruits!" :

* **Le Volume :** Il contient plus de 90 000 images réparties en plus de 130 catégories de fruits et légumes. Traiter un tel volume sur une seule machine commence à être lent, ce qui justifie parfaitement l'utilisation de notre architecture distribuée avec Apache Spark.
* **La Standardisation :** Toutes les images sont en couleurs (RGB) et mesurent 100 x 100 pixels. De plus, les fruits sont photographiés sur un fond blanc propre. Cette uniformité nous fait gagner un temps précieux car nous n'avons pas besoin de faire de détourage complexe lors du pré-traitement.
* **L'Organisation :** Les images sont structurées dans des arborescences de dossiers (un dossier pour l'entraînement, un pour le test), et chaque sous-dossier porte le nom de l'espèce du fruit (par exemple : `Training/Apple Braeburn/`). Le nom du dossier nous donne donc directement le "label" (la réponse) associé à l'image.

Pour construire notre **Brique A** (le chargement), notre première tâche est de lire cette montagne de fichiers. 

Dans un environnement Python classique (sur ton propre ordinateur), si tu devais écrire un script pour parcourir automatiquement tous ces sous-dossiers et récupérer la liste de tous les chemins d'accès des fichiers `.jpg`, quelle bibliothèque native de Python utiliserais-tu ?

### Étape 1 : Comprendre le Terrain de Jeu (Architecture)

L'alternant a utilisé **AWS EMR (Elastic MapReduce)**.

C'est quoi EMR ? Imagine que tu dois éplucher 10 000 pommes.
* **Approche classique :** Tu es seul dans ta cuisine. Ça va prendre une éternité.
* **Approche EMR :** Tu loues une usine avec 50 personnes. Tu donnes les ordres (le code), et ils épluchent tous en même temps (le cluster).



[Image of AWS EMR architecture diagram]


**Ton rôle aujourd'hui :**
On ne vas pas *entraîner* l'intelligence artificielle tout de suite. On va d'abord **préparer la nourriture** pour l'entraînement. C'est ce qu'on appelle le **Pre-processing** et l'**Extraction de Features**.

---

### Étape 2 : La Stratégie Technique (Le Plan de l'Alternant)

Voici les briques qu'on doit assembler :

#### Brique A : Chargement des données (Load)
Les images sont sur Kaggle (le lien que tu as), mais dans la vraie vie chez "Fruits!", elles seront sur **AWS S3** (le Cloud).
* *Défi :* Charger des images binaires (jpg) dans un format que Spark (notre moteur Big Data) peut comprendre.

#### Brique B : Extraction de caractéristiques (Featurization)
Une image, pour un ordinateur, c'est juste un tableau géant de chiffres (pixels).
Si une image fait 100 x 100 pixels en couleur (RGB), cela fait 100 x 100 x 3 = 30 000 chiffres par image. 

> **L'astuce :** Au lieu de donner l'image brute au modèle, on va utiliser un réseau de neurones déjà entraîné (comme **MobileNet** ou **ResNet**) juste pour transformer l'image en une liste de nombres plus petite mais plus "intelligente". C'est le **Transfer Learning**.

##### UDF signifie User Defined Function (Fonction Définie par l'Utilisateur).
Spark possède plein de fonctions intégrées pour manipuler les données (compter, faire des moyennes, filtrer...). Mais Spark ne sait pas nativement comment utiliser un modèle d'Intelligence Artificielle complexe comme MobileNet.

La UDF, c'est le "mode d'emploi" que tu vas scotcher sur la machine. Elle traduit ton code Python classique pour que l'usine Spark comprenne comment l'exécuter sur chaque fruit, en parallèle.

Pour être très performants, on va même utiliser une Pandas UDF. Au lieu de traiter les images une par une (ce qui serait lent), elle permet à chaque ouvrier de traiter un "cagette" entière d'images à la fois. 

L'UDF (le mode d'emploi pour nos serveurs) va  dire à chaque nœud du cluster de faire exactement ceci sur sa pile d'images :

1. Ouvrir le fichier image binaire.
2. Le redimensionner et le normaliser.
3. Le passer dans MobileNet pour extraire les features (les caractéristiques mathématiques de l'image).


#### Brique C : Réduction de Dimension (PCA)
Même avec le Transfer Learning, on peut avoir trop de données. On va utiliser l'**ACP (Analyse en Composantes Principales)**.
* *Analogy :* C'est comme prendre l'ombre d'un objet. L'ombre est en 2D (plus simple), mais si tu la regardes bien, tu reconnais quand même l'objet qui était en 3D. L'ACP garde l'essentiel de l'information en réduisant la complexité.

#### Brique D : Sauvegarde (Write)
On enregistre le résultat (souvent au format **Parquet**, qui est très rapide) pour que les Data Scientists puissent plus tard entraîner le modèle de classification.

---

###  Exécution locale (Niveau 1)

On commence par faire tourner la logique en "local" (sur une petite échelle) avant de lancer la grosse artillerie.

Le notebook de l'alternant utilise des librairies comme `pandas`, `scikit-learn` ou `TensorFlow`. Pour passer à l'échelle, on va devoir traduire cela en **PySpark** (Python + Spark).

Voici un aperçu de la différence :

| Action | Approche "Classique" (Pandas/Sklearn) | Approche "Big Data" (PySpark) |
| :--- | :--- | :--- |
| **Les données** | Tout est chargé dans la RAM du PC. | Les données sont coupées en morceaux et réparties sur plusieurs serveurs. |
| **Le traitement** | Une ligne après l'autre (séquentiel). | Tout le monde travaille en même temps (parallèle). |
| **L'image** | `numpy array` | `Spark DataFrame` (colonne binaire) |

---

### Mise en place sous Spark


docker-compose up -d

## Create the Bucket First
You can create the bucket directly through the container with this command:

```Bash
docker exec -it localstack_fruits awslocal s3 mb s3://p8-data-fruits
```
Once that's done, your original command should work perfectly.

## Double-Check the Buckets
If you want to see what buckets currently exist in your LocalStack environment, run:

```Bash
docker exec -it localstack_fruits awslocal s3 ls
```

## Pro-Tip: The "Wait" Strategy
If you're running this as part of a script, it's often helpful to chain the "Make Bucket" (mb) command with your upload command using &&. This ensures the bucket exists before the upload starts:

```Bash
docker exec -it localstack_fruits sh -c "awslocal s3 mb s3://p8-data-fruits; find /data/Banana/ -name '*.jpg' | head -n 10 | xargs -I {} awslocal s3 cp {} s3://p8-data-fruits/training/Banana/"
```


## Mise en production
La commande est  **`spark-submit`**.

Pour le déploiement du code en production: Au lieu de lancer Python classiquement, on demande à Spark de prendre en charge ton script et de le présenter au gestionnaire de cluster. 

Depuis le terminal Debian, la commande ressemblera concrètement à ceci :

```bash
spark-submit --master yarn extraction_features.py
```

Le paramètre `--master yarn` est crucial ici : il indique à Spark de ne pas essayer de s'exécuter tout seul en local, mais d'aller toquer à la porte de **YARN** pour lui demander officiellement les fameux "5 Go de RAM et 3 cœurs" que nous avons configurés dans le script.

Dès que l'appui sur *Entrée* :
1. Le *Driver* (le chef) démarre.
2. Il lit ton code et prépare son plan d'action (le DAG).
3. Il arrive à la ligne `df_reduit.write.parquet(...)`, ce qui déclenche l'alerte générale.
4. YARN crée un *Executor* (l'ouvrier) avec les ressources demandées.
5. L'ouvrier charge le modèle, lit les images sur HDFS en parallèle, extrait les features, réduit la dimension et écrit le résultat final.

## Perspectives d'utilisation

Grâce à notre pipeline d'ingénierie, les Data Scientists n'ont plus besoin de gérer des milliers de fichiers images lourds et complexes. Ils récupèrent un jeu de données "prêt à l'emploi".

Voici comment se déroule cette dernière étape :

* **1. La lecture simplifiée :** Ils peuvent lire notre fichier Parquet directement depuis HDFS, soit avec Spark, soit même avec la bibliothèque classique `pandas` si le fichier compressé est devenu assez léger. Le tableau ne contient plus que deux éléments essentiels : le nom du fruit (la cible) et nos `features_reduites` (la liste de 50 nombres).
* **2. L'entraînement du Classifieur :** Ces 50 nombres représentent "l'empreinte digitale" mathématique de l'image. Les Data Scientists vont utiliser ces empreintes comme données d'entrée (X) pour entraîner un algorithme de classification rapide (comme un *Random Forest* ou un *Support Vector Machine*). L'algorithme va simplement chercher les règles de décision : "Quand les nombres à la position 12 et 45 de la liste sont élevés, c'est généralement une banane ".
* **3. Le déploiement :** Une fois ce modèle final entraîné, il est sauvegardé et associé à notre étape d'extraction MobileNet pour former l'application finale "Fruits!".



En repensant à la chaîne de transformation qu'on a  construit (extraction avec MobileNet puis réduction avec l'ACP), on fait un bilan sur l'efficacité de cette méthode.


Le gain de temps et d'efficacité est monumental. En faisant un petit calcul mathématique pour illustrer cela : une image en couleur redimensionnée pour MobileNet fait 224 x 224 pixels, sur 3 canaux de couleurs (Rouge, Vert, Bleu). Cela représente 224 x 224 x 3 = 150 528 valeurs numériques par image.

En passant ces images dans notre usine PySpark, on a accompli deux exploits qui facilitent grandement le travail de l'équipe Data Science :
1.  **Le Transfer Learning (MobileNet)  :** on a délégué la partie la plus complexe (comprendre les formes, les textures) à une IA pré-entraînée.
2.  **La réduction de dimension (PCA)  :** on a compressé cette intelligence pour n'en garder que l'essentiel.



Au lieu de jongler avec plus de 150 000 variables complexes, le modèle de classification final n'a plus qu'à analyser **50 nombres** bien ordonnés par image. 

Résultat : les Data Scientists peuvent entraîner, ajuster et tester des dizaines d'algorithmes différents en quelques minutes sur un simple ordinateur portable, au lieu d'attendre des jours en faisant chauffer des serveurs très coûteux. 


### Conteneurisation
En lançant la commande docker-compose up -d --scale spark-worker=2, on obtient un cluster avec 1 Chef et 2 Ouvriers qui tournent en arrière-plan et qui ont accès aux données.

Pour lancer concrètement le travail.

```bash
docker-compose up -d --build
```

```bash
docker exec -it dev_spark-master spark-submit --master spark://spark-master:7077 /app/extraction_features.py
```

* **`-it`** : Permet de garder le terminal ouvert pour voir les logs et la progression s'afficher en direct.
* **`/app/extraction_features.py`** : C'est le chemin du script *à l'intérieur* du conteneur.

On a maintenant une architecture complète simulée par Docker Compose ! 

Cependant, il reste un tout dernier défi technique à anticiper avant que cela ne fonctionne parfaitement. Dans le fichier `docker-compose.yml`, on a utilisé l'image Docker officielle `bitnami/spark:latest`. Cette image de base est géniale car elle contient déjà Java, Python et Spark pré-installés.

Dans la **Brique B** (Pandas UDF), on utilise des outils très spécifiques pour manipuler les images et faire de l'IA.
