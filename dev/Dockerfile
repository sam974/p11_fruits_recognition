# On part de l'image officielle comme base
FROM bitnamilegacy/spark:3.5.1

# On passe en mode administrateur (root) pour avoir le droit d'installer des choses
USER root 

# On copie notre liste de courses dans le conteneur
COPY requirements.txt /tmp/

# On installe les bibliothèques Python
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# On remet l'utilisateur standard de Spark pour des raisons de sécurité
USER 1001