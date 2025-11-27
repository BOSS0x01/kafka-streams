# Rapport Kafka text pipeline

Résumé : lecture → nettoyage → filtrage → routage

- Capture 1 — Création des topics

    - <!-- COMMENTAIRE: Capture montrant la création des topics text-input, text-clean et text-dead-letter. -->
    - ![topics](screenshots/topics.png)

- Capture 2 — Envoi dans `text-input`

    - <!-- COMMENTAIRE: Capture montrant l'envoi de plusieurs messages (valides/invalide). -->
    - ![producer](screenshots/producer.png)

- Capture 3 — Routes vers `text-clean` / `text-dead-letter`
    - <!-- COMMENTAIRE: Capture montrant les messages propres dans text-clean et les rejets dans text-dead-letter. -->
    - ![consumers](screenshots/consumers.png)

Notes :

- Mots interdits exemples: HACK, SPAM, XXX
- Longueur maximale: 100 caractères (après nettoyage)

