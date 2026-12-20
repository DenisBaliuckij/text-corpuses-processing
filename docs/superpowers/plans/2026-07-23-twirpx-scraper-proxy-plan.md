# twirpx-scraper Proxy Support + Login Fallback Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Route twirpx-scraper's Playwright traffic through the pipeline's existing DB-backed proxy pool, and add a password-based login fallback for when a new proxy IP invalidates the current cookie session.

**Architecture:** A new self-contained `db_proxy.py` module (no dependency on this repo's `dags/` package) fetches a proxy via the same `GetLatestFreeProxy`/`MarkProxyAsBroken`/`MarkProxySuccess` stored procedures the Airflow DAGs use, connecting over `host.docker.internal:1433` with a new minimally-privileged SQL login. `parsing_twirpx.py` wires that proxy into its existing (currently-unused) `chromium.launch(proxy=...)` call and gains a login-form fallback for when cookies fail.

**Tech Stack:** Python 3.11, Playwright (async), pyodbc + ODBC Driver 18 for SQL Server, pytest + unittest.mock, Docker.

## Global Constraints

- No credential (DB password, twirpx.com login) may ever be printed by Claude, embedded in a git-committed file, or requested from the user via a mechanism that re-exposes it in the chat transcript (the `!` shell-passthrough does **not** hide values — see `feedback_shell_passthrough_secrecy` memory).
- `db_proxy.py` must not import anything from this repo's `dags/` package — twirpx-scraper stays a fully self-contained ad hoc project (same convention as `grammarwatch`/`glottolog`).
- One proxy is selected once per container run (at startup), not rotated mid-run.
- The new SQL login (`twirpx_readonly`) gets `EXECUTE` on exactly three stored procedures — `GetLatestFreeProxy`, `MarkProxyAsBroken`, `MarkProxySuccess` — and nothing else.
- Files exist in two places that must both be updated: `C:\Repositories\Grammar\` (local mirror) and `/home/s939/twirpx_scraper/` (host, bind-mounted into the container at `/app`).
- `/home/s939/twirpx_scraper/twirpx.env` already contains `TWIRPX_USERNAME`/`TWIRPX_PASSWORD` (written earlier this session) — any step touching this file must **append**, never overwrite.
- Applying the SQL migration to production and recreating the `twirpx-scraper` container are live production writes — do not run them without the user's explicit go-ahead at execution time, per this repo's established norm for DB/container changes.

---

### Task 1: SQL migration for the new low-privilege login

**Files:**
- Create: `Database/database-v0.29.sql`

**Interfaces:**
- Produces: a SQL Server login `twirpx_readonly` with `EXECUTE` grants on `[dbo].[GetLatestFreeProxy]`, `[dbo].[MarkProxyAsBroken]`, `[dbo].[MarkProxySuccess]` — consumed by Task 2's `db_proxy.py` (`MSSQL_USER` defaults to this name) and applied for real in Task 5.

- [ ] **Step 1: Write the migration file**

```sql
-- Creates a minimally-privileged SQL login for the twirpx-scraper ad hoc
-- container's proxy lookups, so it doesn't need the DAGs' full 'sa' access
-- (confirmed via the real production configs.json that the DAGs themselves
-- connect as 'sa' - there is no existing scoped-down login to reuse).
-- The placeholder password below is never applied as-is: the real
-- production password is generated fresh and substituted at deploy time
-- (see docs/superpowers/plans/2026-07-23-twirpx-scraper-proxy-plan.md, Task 5).
USE [master]
GO
CREATE LOGIN [twirpx_readonly] WITH PASSWORD = N'<CHANGE_ME_ON_APPLY>', CHECK_POLICY = ON;
GO
USE [TextCorpuses]
GO
CREATE USER [twirpx_readonly] FOR LOGIN [twirpx_readonly];
GO
GRANT EXECUTE ON [dbo].[GetLatestFreeProxy] TO [twirpx_readonly];
GO
GRANT EXECUTE ON [dbo].[MarkProxyAsBroken] TO [twirpx_readonly];
GO
GRANT EXECUTE ON [dbo].[MarkProxySuccess] TO [twirpx_readonly];
GO
```

- [ ] **Step 2: Sanity-check the grants against Task 2's proc names**

Confirm the three procedure names above exactly match what `db_proxy.py` (Task 2) calls — `GetLatestFreeProxy`, `MarkProxyAsBroken`, `MarkProxySuccess`. (This is a placeholder-DDL file, not something to execute yet — no live DB to run it against locally, and the real application happens in Task 5 with a generated password, not this file's literal text.)

- [ ] **Step 3: Commit**

```bash
git add Database/database-v0.29.sql
git commit -m "feat: add scoped SQL login for twirpx-scraper proxy lookups"
```

---

### Task 2: `db_proxy.py` — standalone DB proxy client

**Files:**
- Create: `C:\Repositories\Grammar\db_proxy.py`
- Create: `C:\Repositories\Grammar\tests\test_db_proxy.py`

**Interfaces:**
- Consumes: env vars `MSSQL_HOST` (default `host.docker.internal`), `MSSQL_PORT` (default `1433`), `MSSQL_DB` (default `TextCorpuses`), `MSSQL_USER` (default `twirpx_readonly`), `MSSQL_PASSWORD` (required, `KeyError` if unset).
- Produces: `get_proxy() -> dict` (keys `'ip'`, `'port'`, `'protocol'`; raises `RuntimeError('No proxy available')` if the pool is empty), `mark_broken(ip: str) -> None`, `mark_success(ip: str) -> None` — consumed by Task 3's `parsing_twirpx.py`.

- [ ] **Step 1: Write the failing tests**

Create `C:\Repositories\Grammar\tests\test_db_proxy.py`:

```python
import sys
import os
from unittest.mock import MagicMock, patch

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db_proxy


def _fake_connection(fetchone_return=None):
    fake_cursor = MagicMock()
    fake_cursor.fetchone.return_value = fetchone_return
    fake_cnxn = MagicMock()
    fake_cnxn.cursor.return_value = fake_cursor
    return fake_cnxn, fake_cursor


def test_get_proxy_returns_dict_from_row(monkeypatch):
    monkeypatch.setenv('MSSQL_PASSWORD', 'testpass')
    fake_cnxn, fake_cursor = _fake_connection(('  1.2.3.4  ', 8080, ' http '))
    with patch('db_proxy.pyodbc.connect', return_value=fake_cnxn):
        result = db_proxy.get_proxy()
    assert result == {'ip': '1.2.3.4', 'port': 8080, 'protocol': 'http'}
    fake_cursor.execute.assert_called_once_with("execute [dbo].[GetLatestFreeProxy]")


def test_get_proxy_raises_when_no_row(monkeypatch):
    monkeypatch.setenv('MSSQL_PASSWORD', 'testpass')
    fake_cnxn, _ = _fake_connection(None)
    with patch('db_proxy.pyodbc.connect', return_value=fake_cnxn):
        with pytest.raises(RuntimeError, match='No proxy available'):
            db_proxy.get_proxy()


def test_mark_broken_calls_correct_proc(monkeypatch):
    monkeypatch.setenv('MSSQL_PASSWORD', 'testpass')
    fake_cnxn, fake_cursor = _fake_connection()
    with patch('db_proxy.pyodbc.connect', return_value=fake_cnxn):
        db_proxy.mark_broken('1.2.3.4')
    fake_cursor.execute.assert_called_once_with(
        "execute [dbo].[MarkProxyAsBroken] @ip = ?", ('1.2.3.4',)
    )
    fake_cnxn.commit.assert_called_once()


def test_mark_success_calls_correct_proc(monkeypatch):
    monkeypatch.setenv('MSSQL_PASSWORD', 'testpass')
    fake_cnxn, fake_cursor = _fake_connection()
    with patch('db_proxy.pyodbc.connect', return_value=fake_cnxn):
        db_proxy.mark_success('1.2.3.4')
    fake_cursor.execute.assert_called_once_with(
        "execute [dbo].[MarkProxySuccess] @ip = ?", ('1.2.3.4',)
    )
    fake_cnxn.commit.assert_called_once()


def test_connection_string_uses_defaults(monkeypatch):
    for var in ('MSSQL_HOST', 'MSSQL_PORT', 'MSSQL_DB', 'MSSQL_USER'):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv('MSSQL_PASSWORD', 'testpass')
    cs = db_proxy._connection_string()
    assert 'Server=host.docker.internal,1433' in cs
    assert 'Database=TextCorpuses' in cs
    assert 'UID=twirpx_readonly' in cs
    assert 'PWD=testpass' in cs


def test_connection_string_requires_password(monkeypatch):
    monkeypatch.delenv('MSSQL_PASSWORD', raising=False)
    with pytest.raises(KeyError):
        db_proxy._connection_string()
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
cd C:\Repositories\Grammar
pip install pyodbc pytest
python -m pytest tests/test_db_proxy.py -v
```

Expected: `ModuleNotFoundError: No module named 'db_proxy'` (or collection error) — the module doesn't exist yet.

- [ ] **Step 3: Write `db_proxy.py`**

Create `C:\Repositories\Grammar\db_proxy.py`:

```python
import os
import pyodbc


def _connection_string() -> str:
    host = os.environ.get('MSSQL_HOST', 'host.docker.internal')
    port = os.environ.get('MSSQL_PORT', '1433')
    database = os.environ.get('MSSQL_DB', 'TextCorpuses')
    user = os.environ.get('MSSQL_USER', 'twirpx_readonly')
    password = os.environ['MSSQL_PASSWORD']
    return (
        f"Driver={{ODBC Driver 18 for SQL Server}};"
        f"Server={host},{port};Database={database};"
        f"UID={user};PWD={password};TrustServerCertificate=yes;Encrypt=yes;"
    )


def get_proxy() -> dict:
    """Returns {'ip', 'port', 'protocol'} via GetLatestFreeProxy.
    Raises RuntimeError if no proxy is available."""
    cnxn = pyodbc.connect(_connection_string())
    cursor = cnxn.cursor()
    cursor.execute("execute [dbo].[GetLatestFreeProxy]")
    row = cursor.fetchone()
    cursor.close()
    cnxn.close()
    if row is None:
        raise RuntimeError('No proxy available')
    return {'ip': str(row[0]).strip(), 'port': row[1], 'protocol': str(row[2]).strip()}


def mark_broken(ip: str) -> None:
    cnxn = pyodbc.connect(_connection_string())
    cursor = cnxn.cursor()
    cursor.execute("execute [dbo].[MarkProxyAsBroken] @ip = ?", (ip,))
    cnxn.commit()
    cursor.close()
    cnxn.close()


def mark_success(ip: str) -> None:
    cnxn = pyodbc.connect(_connection_string())
    cursor = cnxn.cursor()
    cursor.execute("execute [dbo].[MarkProxySuccess] @ip = ?", (ip,))
    cnxn.commit()
    cursor.close()
    cnxn.close()
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
python -m pytest tests/test_db_proxy.py -v
```

Expected: 6 passed.

- [ ] **Step 5: Commit**

```bash
git init  # only if C:\Repositories\Grammar has no repo yet — check `git status` first; it currently has none, this is a plain file tree, so this step is a no-op reminder, not an actual git init (this project is NOT tracked in the main text-corpuses-processing repo and has no git repo of its own per earlier investigation this session — skip committing, these files are plain, uncommitted files on disk, matching how this whole ad hoc project already exists).
```

(No commit here — `C:\Repositories\Grammar` is a plain directory, not a git repo, confirmed earlier this session. Just leave the files written.)

---

### Task 3: Wire proxy + login fallback into `parsing_twirpx.py`

**Files:**
- Modify: `C:\Repositories\Grammar\parsing_twirpx.py:17` (imports)
- Modify: `C:\Repositories\Grammar\parsing_twirpx.py:63` (remove unused `PROXY_LIST`)
- Modify: `C:\Repositories\Grammar\parsing_twirpx.py:132-163` (`authorize()`)
- Modify: `C:\Repositories\Grammar\parsing_twirpx.py:501-502` (proxy selection in `main()`)
- Modify: `C:\Repositories\Grammar\parsing_twirpx.py:574-577` (authorize call site in `main()`)

**Interfaces:**
- Consumes: `db_proxy.get_proxy() -> dict`, `db_proxy.mark_broken(ip)`, `db_proxy.mark_success(ip)` from Task 2.
- Produces: `authorize(page, context) -> str` now returns one of `"ok"`, `"proxy_error"`, `"auth_error"` (was `bool`) — no other code in this file calls `authorize()` besides `main()`, so this is a self-contained signature change.

- [ ] **Step 1: Add the import**

In `parsing_twirpx.py`, current lines 17-18:

```python
import sys

# Принудительно устанавливаем политику для Windows (если сервер Windows)
```

Change to:

```python
import sys

import db_proxy

# Принудительно устанавливаем политику для Windows (если сервер Windows)
```

- [ ] **Step 2: Remove the unused `PROXY_LIST` placeholder**

Current line 63:

```python
PROXY_LIST = []  # заполните при необходимости
```

Delete this line entirely (proxy now comes from `db_proxy.get_proxy()`, wired in Step 4 below).

- [ ] **Step 3: Replace `authorize()`**

Current lines 132-163:

```python
async def authorize(page: Page, context: BrowserContext) -> bool:
    if not await load_cookies(context, COOKIES_FILE):
        return False

    ua = random.choice(USER_AGENTS)
    await page.set_extra_http_headers({
        'User-Agent': ua,
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8',
        'Accept-Language': 'ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7',
        'Accept-Encoding': 'gzip, deflate, br',
        'Sec-Fetch-Dest': 'document',
        'Sec-Fetch-Mode': 'navigate',
        'Sec-Fetch-Site': 'none',
        'Sec-Fetch-User': '?1',
        'Cache-Control': 'max-age=0',
    })
    await asyncio.sleep(random.uniform(2, 5))

    if not await goto_with_retry(page, "https://www.twirpx.com/"):
        return False

    try:
        await page.wait_for_selector(".user-menu .name", timeout=120000)
        print("✅ Авторизация по кукам успешна.")
        return True
    except:
        if await page.locator("a[href='/login/']").count() > 0:
            print("⚠️ Куки недействительны. Требуется вход (допишите логику).")
            return False
        else:
            print("⚠️ Индикатор авторизации не найден, но продолжаем.")
            return True
```

Replace with:

```python
async def authorize(page: Page, context: BrowserContext) -> str:
    """Returns 'ok', 'proxy_error' (couldn't even reach the site), or
    'auth_error' (reached the site but couldn't log in)."""
    cookies_loaded = await load_cookies(context, COOKIES_FILE)

    ua = random.choice(USER_AGENTS)
    await page.set_extra_http_headers({
        'User-Agent': ua,
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8',
        'Accept-Language': 'ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7',
        'Accept-Encoding': 'gzip, deflate, br',
        'Sec-Fetch-Dest': 'document',
        'Sec-Fetch-Mode': 'navigate',
        'Sec-Fetch-Site': 'none',
        'Sec-Fetch-User': '?1',
        'Cache-Control': 'max-age=0',
    })
    await asyncio.sleep(random.uniform(2, 5))

    if not await goto_with_retry(page, "https://www.twirpx.com/"):
        return "proxy_error"

    if cookies_loaded:
        try:
            await page.wait_for_selector(".user-menu .name", timeout=120000)
            print("✅ Авторизация по кукам успешна.")
            return "ok"
        except Exception:
            print("⚠️ Куки недействительны или истекли.")

    username = os.environ.get('TWIRPX_USERNAME')
    password = os.environ.get('TWIRPX_PASSWORD')
    if not username or not password:
        print("⚠️ TWIRPX_USERNAME/TWIRPX_PASSWORD не заданы, вход по паролю недоступен.")
        return "auth_error"

    print("🔑 Пробуем вход по логину/паролю...")
    try:
        await page.locator('input[type="email"], input[name*="mail" i], input[name*="login" i]').first.fill(username)
        await page.locator('input[type="password"]').first.fill(password)
        await page.locator('button:has-text("Войти"), input[type="submit"][value*="Войти" i]').first.click()
        await page.wait_for_selector(".user-menu .name", timeout=30000)
    except Exception as e:
        print(f"❌ Вход по логину/паролю не удался: {e}")
        return "auth_error"

    print("✅ Авторизация по логину/паролю успешна.")
    fresh_cookies = await context.cookies()
    with open(COOKIES_FILE, 'w', encoding='utf-8') as f:
        json.dump(fresh_cookies, f, ensure_ascii=False, indent=2)
    print(f"💾 Обновлён {COOKIES_FILE} ({len(fresh_cookies)} кук).")
    return "ok"
```

- [ ] **Step 4: Wire proxy selection into `main()`**

Current lines 501-502 (inside `async with async_playwright() as p:`):

```python
    async with async_playwright() as p:
        proxy = random.choice(PROXY_LIST) if PROXY_LIST else None
```

Replace with:

```python
    async with async_playwright() as p:
        try:
            proxy_info = db_proxy.get_proxy()
        except RuntimeError as e:
            print(f"❌ {e}. Ожидание перед выходом.")
            await asyncio.sleep(300)
            return

        proxy = {"server": f"{proxy_info['protocol']}://{proxy_info['ip']}:{proxy_info['port']}"}
        print(f"🌐 Используем прокси {proxy['server']}")
```

(The `browser = await p.chromium.launch(..., proxy=proxy)` call a few lines below is unchanged — it already consumes the `proxy` variable.)

- [ ] **Step 5: Handle the new `authorize()` return values**

Current lines 574-577:

```python
        if not await authorize(page, context):
            print("❌ Авторизация не удалась. Завершаем.")
            await browser.close()
            return
```

Replace with:

```python
        auth_result = await authorize(page, context)
        if auth_result != "ok":
            if auth_result == "proxy_error":
                print("❌ Прокси недоступен, помечаем как нерабочий.")
                db_proxy.mark_broken(proxy_info['ip'])
            else:
                print("❌ Авторизация не удалась (недействительные куки и учётные данные, либо форма входа изменилась).")
            await browser.close()
            if auth_result == "proxy_error":
                await asyncio.sleep(300)
            return

        db_proxy.mark_success(proxy_info['ip'])
```

- [ ] **Step 6: Manual smoke-check of the diff**

There is no automated test harness for this file (no existing test suite for this ad hoc project, and a real browser + real twirpx.com login can't be exercised in an automated unit test here). Instead:

```bash
cd C:\Repositories\Grammar
python -c "import ast; ast.parse(open('parsing_twirpx.py', encoding='utf-8').read())"
```

Expected: no output (file parses as valid Python — catches typos/indentation mistakes before deployment). Live verification of the login-form selectors happens in Task 5's deployment step, against the real site through a real proxy.

- [ ] **Step 7: No commit** (matches Task 2 — this directory has no git repo)

---

### Task 4: Dockerfile + requirements.txt updates

**Files:**
- Modify: `C:\Repositories\Grammar\Dockerfile`
- Modify: `C:\Repositories\Grammar\requirements.txt`

**Interfaces:**
- Produces: an image with `pyodbc` importable and the Microsoft ODBC Driver 18 installed, so Task 2's `db_proxy.py` can actually connect at container runtime.

- [ ] **Step 1: Add `pyodbc` to requirements**

Current `requirements.txt`:

```
playwright
aiohttp
```

Replace with:

```
playwright
aiohttp
pyodbc
```

- [ ] **Step 2: Add the ODBC driver install to the Dockerfile**

Current `Dockerfile`:

```dockerfile
FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends xvfb xauth \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN playwright install --with-deps chromium

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

CMD ["/entrypoint.sh"]
```

Replace with:

```dockerfile
FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends xvfb xauth \
    && rm -rf /var/lib/apt/lists/*

# Microsoft ODBC Driver 18 for SQL Server (required by pyodbc on Linux) -
# same install recipe as this repo's own Dockerfile.airflow.
RUN apt-get update && apt-get install -y --no-install-recommends \
        curl \
        gnupg2 \
        apt-transport-https \
        unixodbc-dev \
    && curl -fsSL https://packages.microsoft.com/keys/microsoft.asc \
        | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg \
    && echo "deb [arch=amd64 signed-by=/usr/share/keyrings/microsoft-prod.gpg] \
https://packages.microsoft.com/debian/12/prod bookworm main" \
        > /etc/apt/sources.list.d/mssql-release.list \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN playwright install --with-deps chromium

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

CMD ["/entrypoint.sh"]
```

(`db_proxy.py` needs no `COPY` line — like `parsing_twirpx.py` and `entrypoint.sh`'s runtime copy, the whole `/app` directory is bind-mounted from `/home/s939/twirpx_scraper/` at container start, per this project's established pattern.)

- [ ] **Step 3: No commit** (no git repo here)

---

### Task 5: Deploy — production DB write + container recreation

**⚠️ This task makes real changes to the production database and a running container. Confirm with the user before running any step in this task if they were not present when it runs — do not execute this task unattended.**

**Files:**
- Sync: `C:\Repositories\Grammar\{db_proxy.py,parsing_twirpx.py,Dockerfile,requirements.txt}` → `/home/s939/twirpx_scraper/` (host)
- Modify: `/home/s939/twirpx_scraper/twirpx.env` (host) — append, don't overwrite (already has `TWIRPX_USERNAME`/`TWIRPX_PASSWORD`)

**Interfaces:**
- Consumes: everything from Tasks 1-4.
- Produces: a running `twirpx-scraper` container using a fresh SQL login and pulling real proxies from the DB.

- [ ] **Step 1: Generate the real SQL login password and apply the migration**

```bash
PW=$(python3 -c "import secrets; print(secrets.token_urlsafe(24))")
ssh corpus-host "docker exec -i apache-airflow-mssql-1 /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P '<SA_PASSWORD_FROM_MEMORY>' -C -Q \"
IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = 'twirpx_readonly')
BEGIN
CREATE LOGIN [twirpx_readonly] WITH PASSWORD = N'$PW', CHECK_POLICY = ON;
END
USE [TextCorpuses];
IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = 'twirpx_readonly')
BEGIN
CREATE USER [twirpx_readonly] FOR LOGIN [twirpx_readonly];
END
GRANT EXECUTE ON [dbo].[GetLatestFreeProxy] TO [twirpx_readonly];
GRANT EXECUTE ON [dbo].[MarkProxyAsBroken] TO [twirpx_readonly];
GRANT EXECUTE ON [dbo].[MarkProxySuccess] TO [twirpx_readonly];
\""
```

Expected: `sqlcmd` reports the statements executed without error (no rows to return — these are DDL/GRANT statements).

- [ ] **Step 2: Append the DB password to `twirpx.env` on the host (without printing it)**

```bash
ssh corpus-host "printf 'MSSQL_PASSWORD=%s\n' '$PW' >> /home/s939/twirpx_scraper/twirpx.env && chmod 600 /home/s939/twirpx_scraper/twirpx.env && wc -l /home/s939/twirpx_scraper/twirpx.env"
```

Expected: `3 /home/s939/twirpx_scraper/twirpx.env` (the two existing `TWIRPX_*` lines plus the new one). This does not print the password itself.

- [ ] **Step 3: Copy the updated files to the host**

```bash
scp "C:\Repositories\Grammar\db_proxy.py" corpus-host:/home/s939/twirpx_scraper/db_proxy.py
scp "C:\Repositories\Grammar\parsing_twirpx.py" corpus-host:/home/s939/twirpx_scraper/parsing_twirpx.py
scp "C:\Repositories\Grammar\Dockerfile" corpus-host:/home/s939/twirpx_scraper/Dockerfile
scp "C:\Repositories\Grammar\requirements.txt" corpus-host:/home/s939/twirpx_scraper/requirements.txt
```

Expected: each `scp` completes with no error output.

- [ ] **Step 4: Rebuild the image**

```bash
ssh corpus-host "docker build -t twirpx-scraper:latest /home/s939/twirpx_scraper"
```

Expected: build completes, ending in `naming to docker.io/library/twirpx-scraper:latest`.

- [ ] **Step 5: Recreate the container with the new flags**

```bash
ssh corpus-host "docker stop twirpx-scraper; docker rm twirpx-scraper; docker run -d --name twirpx-scraper --restart unless-stopped --add-host=host.docker.internal:host-gateway --env-file /home/s939/twirpx_scraper/twirpx.env -v /home/s939/twirpx_scraper:/app twirpx-scraper:latest"
```

Expected: prints the new container ID, no error.

- [ ] **Step 6: Verify the proxy is being picked up and login succeeds**

```bash
sleep 20
ssh corpus-host "docker ps -a --filter name=twirpx-scraper --format 'table {{.Names}}\t{{.Status}}'; docker inspect twirpx-scraper --format 'RestartCount: {{.RestartCount}}'; docker logs --tail 30 twirpx-scraper 2>&1"
```

Expected: `RestartCount: 0`, container `Up`, and a `🌐 Используем прокси ...` log line followed by either `✅ Авторизация по кукам успешна.` or `✅ Авторизация по логину/паролю успешна.` — **not** `❌ Прокси недоступен` or `❌ Вход по логину/паролю не удался`.

If login fails specifically at the password-form-fill step, the site's actual login form selectors differ from what Task 3 guessed (documented risk in the design spec) — re-inspect the live page (now reachable through the working proxy) and adjust the three `page.locator(...)` selectors in `authorize()` accordingly, then repeat Steps 3-6 for just the changed file.

- [ ] **Step 7: Confirm the DB feedback loop is wired correctly**

```bash
ssh corpus-host "docker exec -i apache-airflow-mssql-1 /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P '<SA_PASSWORD_FROM_MEMORY>' -C -d TextCorpuses -Q \"SELECT TOP 5 IP, LastChecked, IsBroken FROM dbo.IPProxy ORDER BY LastChecked DESC\""
```

Expected: the proxy IP used in Step 6's logs appears with a recently-updated `LastChecked` (from `MarkProxySuccess`) and `IsBroken = 0`, confirming `mark_success`/`mark_broken` are actually reaching the DB.

---

## Self-Review Notes

- **Spec coverage:** Task 1 covers the new SQL login; Task 2 covers `db_proxy.py`; Task 3 covers the proxy-wiring + login-fallback code changes in `parsing_twirpx.py`; Task 4 covers the Dockerfile/ODBC driver; Task 5 covers all deployment steps (migration application, env file, image rebuild, container recreation, verification) from the spec's "Deployment" and "Testing / validation plan" sections. No spec section is without a task.
- **Placeholders:** The only literal placeholder text (`<CHANGE_ME_ON_APPLY>` in the committed SQL file, `<SA_PASSWORD_FROM_MEMORY>` in Task 5's deploy commands) are intentional — real secrets that must never be committed or printed, substituted at execution time from already-established credentials, not unresolved plan gaps.
- **Type consistency:** `authorize()`'s return type change from `bool` to `str` (`"ok"`/`"proxy_error"`/`"auth_error"`) is applied consistently at its only call site (Task 3, Step 5) — no other function in the file calls `authorize()`.
