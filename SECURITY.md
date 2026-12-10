# Sécurité

Signalez une vulnérabilité en privé, par un « security advisory » GitHub de ce dépôt
(onglet *Security* → *Report a vulnerability*), jamais par une issue publique.
Nous accusons réception sous 3 jours ouvrés.

## Ce que fait ce paquet

- Il n'envoie des données qu'à l'URL de plateforme que vous configurez (`TEST_ANALYTICS_URL`),
  avec la clé d'API que vous fournissez (`TEST_ANALYTICS_API_KEY`) ; utilisez une URL `https://`.
- Aucune télémétrie, aucun autre destinataire.
- Une erreur d'envoi ne change jamais le résultat de vos tests.
