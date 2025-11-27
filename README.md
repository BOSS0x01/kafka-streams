# Kafka Streams TP Tasks

On souhaite implémenter une application Kafka Streams qui traite des messages texte envoyés dans un topic Kafka.

## Tâches à réaliser

- Créer les topics suivants :
    - text-input
    - text-clean
    - text-dead-letter
![topic creation.png](screenshots/topic%20creation.png)
- Lire les messages du topic text-input. Chaque message est une simple chaîne de caractères.

- Effectuer les traitements suivants :
    - Supprimer les espaces avant/après (trim)
    - Remplacer les espaces multiples par un seul espace
    - Convertir la chaîne en majuscules

- Filtrer les messages selon les règles suivantes :
    - Rejeter les messages vides ou constitués uniquement d’espaces
    - Rejeter les messages contenant certains mots interdits (ex. : HACK, SPAM, XXX)
    - Rejeter les messages dépassant une longueur de 100 caractères

- Routage :
    - Les messages valides (après filtrage + nettoyage) sont envoyés dans le topic text-clean
    - Les messages invalides sont envoyés tels quels dans le topic text-dead-letter

- Tester :
    - Envoyer plusieurs messages (valides / invalides) dans text-input
