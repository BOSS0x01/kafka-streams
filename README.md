# Kafka Streams TP Tasks

On souhaite implémenter une application Kafka Streams qui traite des messages texte envoyés dans un topic Kafka.

## Tâches à réaliser

- Créer les topics suivants :
    - text-input
    - text-clean
    - text-dead-letter
![topic creation.png](screenshots/topic%20creation.png)
- Lire les messages du topic text-input. Chaque message est une simple chaîne de caractères.
![Screenshot 2025-11-28 000121.png](screenshots/Screenshot%202025-11-28%20000121.png)
- Effectuer les traitements suivants :
    - Supprimer les espaces avant/après (trim)
![Screenshot 2025-12-09 092022.png](screenshots/Screenshot%202025-12-09%20092022.png)
    - Remplacer les espaces multiples par un seul espace
![img.png](screenshots/img.png)
    - Convertir la chaîne en majuscules
![img_1.png](screenshots/img_1.png)
- Filtrer les messages selon les règles suivantes :
    - Rejeter les messages vides ou constitués uniquement d’espaces
    - Rejeter les messages contenant certains mots interdits (ex. : HACK, SPAM, XXX)
    - Rejeter les messages dépassant une longueur de 100 caractères

- Routage :
    - Les messages valides (après filtrage + nettoyage) sont envoyés dans le topic text-clean
    - Les messages invalides sont envoyés tels quels dans le topic text-dead-letter

- Tester :
    - Envoyer plusieurs messages (valides / invalides) dans text-input
