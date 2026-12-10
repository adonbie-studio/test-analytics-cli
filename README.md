# test-analytics-cli

CLI `test-analytics` et adaptateurs Python de Test Analytics : dépôt des rapports de tests
(JUnit, Robot, Playwright, Cucumber, JMeter, k6, couverture…), plugin pytest et listener
Robot Framework du mode live. Python 3.10 ou plus. Licence MIT.

```bash
pip install test-analytics-cli
export TEST_ANALYTICS_URL=https://votre-instance TEST_ANALYTICS_API_KEY=ta_…
test-analytics upload --format junit-xml --file reports/junit.xml
test-analytics run --format junit-xml --file reports -- pytest --junitxml=reports/junit.xml
```

Mode live (facultatif) : `TEST_ANALYTICS_LIVE=1` active le plugin pytest (installé avec le
paquet, inerte sinon) ; Robot Framework : `robot --listener test_analytics_cli.live.robot_listener.LiveListener …`.

Guide complet : section « Intégration » de votre instance Test Analytics.

## Ce qui est envoyé

- `upload` / `run` : le fichier de rapport tel quel, plus le projet, la branche, le commit,
  l'identifiant de build et l'environnement (options ou variables `TEST_ANALYTICS_*`, sinon le
  dépôt git courant pour la branche et le commit).
- Mode live : par test, son identité (suite, classe, nom), son statut, sa durée, son numéro
  d'essai et l'identifiant du worker. Ni sortie console ni variable d'environnement.
- Destinataire unique : `TEST_ANALYTICS_URL`. Aucune télémétrie.

Codes de sortie : 0 succès, 2 configuration, 3 authentification, 4 rapport refusé,
5 échec ou délai dépassé, 6 plateforme injoignable, 10 quality gate en échec (`gate`).
Sans `--strict`, un envoi en erreur ne fait pas échouer la CI.

## Développement

```bash
uv sync
uv run ruff check . && uv run ruff format --check .
uv run pytest
```
