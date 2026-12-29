# Деплой futures через project_hub на VPS

GitHub Action [`.github/workflows/deploy.yml`](../.github/workflows/deploy.yml) по SSH:

```bash
cd "$DEPLOY_PATH"
git fetch origin master
git reset --hard origin/master
node scripts/sync-services.mjs --only futures --force
```

Триггеры: push в `master` или `portal-integration`, либо вручную (Actions → **Redeploy futures via project_hub**).

Secrets те же, что у wallet: `DEPLOY_HOST`, `DEPLOY_USER`, `DEPLOY_SSH_KEY`, `DEPLOY_SSH_PASSPHRASE`, `DEPLOY_PATH` (абсолютный путь к `project_hub`), optional `DEPLOY_PORT`.

Перед первым sync в `config/services.yaml` хаба должна быть запись `id: futures`. На VPS нужен Python 3: `python3`.
