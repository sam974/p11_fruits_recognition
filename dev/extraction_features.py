# ==============================================================================
# SCRIPT : extraction_features.py
# PROJET : Fruits! - Application de reconnaissance visuelle
# ARCHITECTURE : Cluster On-Premise (HDFS / YARN)
# ==============================================================================

import io
import pandas as pd
import numpy as np
from PIL import Image

from pyspark.sql import SparkSession
from pyspark.sql.functions import pandas_udf, col
from pyspark.ml.feature import PCA

# --- Simulation du chargement du modèle (TensorFlow/Keras) ---
from tensorflow.keras.applications.mobilenet import MobileNet, preprocess_input
# Note : En réalité, on charge les poids pré-entraînés ici
modele_mobilenet = MobileNet(weights='imagenet', include_top=False, pooling='avg')

# ==============================================================================
# INITIALISATION ET CONFIGURATION DU CLUSTER YARN
# ==============================================================================
spark = SparkSession.builder \
    .appName("Fruits_Feature_Extraction") \
    .config("spark.driver.memory", "1g") \
    .config("spark.driver.cores", "1") \
    .config("spark.executor.memory", "5g") \
    .config("spark.executor.cores", "3") \
    .getOrCreate()

# ==============================================================================
# DIFFUSION DU MODÈLE (BROADCAST)
# ==============================================================================
# On envoie le modèle "cerveau" à tous les ouvriers une seule fois
modele_diffuse = spark.sparkContext.broadcast(modele_mobilenet)

# ==============================================================================
# BRIQUE B : MODE D'EMPLOI (PANDAS UDF)
# ==============================================================================
@pandas_udf('array<float>')
def extraire_features(colonne_images: pd.Series) -> pd.Series:
    modele = modele_diffuse.value # Chaque ouvrier ouvre l'enveloppe
    resultats = []
    
    for octets_bruts in colonne_images:
        # 1. Ouverture et Redimensionnement
        image_pil = Image.open(io.BytesIO(octets_bruts))
        image_redimensionnee = image_pil.resize((224, 224))
        image_array = np.array(image_redimensionnee)
        
        # 2. Normalisation spécifique à MobileNet
        image_normalisee = preprocess_input(image_array)
        image_batch = np.expand_dims(image_normalisee, axis=0)
        
        # 3. Extraction par l'IA
        features = modele.predict(image_batch)
        resultats.append(features[0].tolist())
        
    return pd.Series(resultats)

# ==============================================================================
# PIPELINE DE TRAITEMENT (LAZY EVALUATION)
# ==============================================================================

# --- BRIQUE A : Chargement distribué depuis HDFS ---
chemin_entree_hdfs = "hdfs:///data/fruits_360/Training"
df_images = spark.read.format("binaryFile") \
    .option("pathGlobFilter", "*.jpg") \
    .option("recursiveFileLookup", "true") \
    .load(chemin_entree_hdfs)

# --- Application de la Brique B ---
df_features = df_images.withColumn("features", extraire_features(col("content")))

# --- BRIQUE C : Réduction de dimension (ACP / PCA) ---
pca = PCA(k=50, inputCol="features", outputCol="features_reduites")
modele_pca = pca.fit(df_features)
df_reduit = modele_pca.transform(df_features)

# --- BRIQUE D : L'Action ! Sauvegarde sur HDFS en Parquet ---
chemin_sortie_hdfs = "hdfs:///data/fruits_360/Features_Output"

# C'est cette ligne qui réveille le cluster et lance vraiment tous les calculs !
df_reduit.write.parquet(chemin_sortie_hdfs)

print("Traitement terminé avec succès ! Les données sont prêtes pour les Data Scientists.")