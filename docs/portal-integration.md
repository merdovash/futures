# Portal integration — Futures dashboard ↔ project_hub

Дашборд остаётся Python-сервисом. Portal запускает его как дочерний процесс: `npm run preview -- --host 127.0.0.1 --port 5176`.

Портал: `C:\projects\portal`. Каталог ведёт на `https://futures.<domain>`, Caddy проксирует на `127.0.0.1:5176`.

```
Browser ── cookie session ──► Caddy
                              ├─ example.com            portal (:5180)
                              └─ futures.example.com    futures (:5176)
                                         │
                                         └─ GET portal /api/auth/me
```

## Auth

Если задан `PORTAL_URL`, дашборд не держит свою учётную запись. Cookie `session` общая с хабом.

`GET /api/auth/me` отвечает `{ user, authRequired, portalUrl }`.

Без сессии HTML-страница открывается и показывает «Войти через Portal». Все `/api/*` кроме `/api/auth/me`, а также `/oauth/*`, отвечают `401`.

Клиент при старте вызывает `/api/auth/me`. Кнопка входа открывает `${PORTAL_URL}/?return=<текущий абсолютный URL>`.

Локально без `PORTAL_URL` авторизация выключена, как раньше.

## Walt

Callback берётся из `WALT_REDIRECT_URI`. Если переменная пустая:

- production + `DOMAIN` → `https://futures.<DOMAIN>/oauth/callback`
- иначе → `http://127.0.0.1:<PORT>/oauth/callback`

Walt принимает публичный HTTPS callback. HTTP на поддомене отклоняется. На VPS регистрируется новый OAuth-клиент: локальный `client_id` привязан к `127.0.0.1`.

## Запись в каталоге портала

`config/services.yaml`:

- id `futures`, subdomain `futures`, port `5176`
- repo `https://github.com/merdovash/futures.git`, branch `portal-integration`
- `install: npm ci`, `migrate: npm run db:migrate`, `build: npm run build`

На VPS должен быть `python3` и `DATABASE_URL` общей базы `finance`. Постоянные данные futures лежат в таблицах `futures_*`. Кэш свечей остаётся в `cache/`. Надёжность индикаторов собирается из `futures_indicator_period_scores`.
