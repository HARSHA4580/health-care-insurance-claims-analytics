"""Small helpers shared by the notebooks: parameters, paths, JDBC. No Spark session logic here."""
from __future__ import annotations

import json
import re
from typing import Dict, List

from .errors import PipelineError

_ID = re.compile(r"^[A-Za-z0-9_\-\.]+$")


def require(params: Dict[str, str], names: List[str]) -> Dict[str, str]:
    """Fail fast with E004 if a mandatory parameter was not supplied by ADF."""
    missing = [n for n in names if not str(params.get(n, "")).strip()]
    if missing:
        raise PipelineError("E004", f"missing notebook parameter(s): {missing}")
    return {n: str(params[n]).strip() for n in names}


def safe_ident(value: str, what: str) -> str:
    if not _ID.match(value):
        raise PipelineError("E003", f"{what} '{value}' contains characters that are not allowed")
    return value


def abfss(container: str, account: str, path: str = "") -> str:
    return f"abfss://{container}@{account}.dfs.core.windows.net/{path.lstrip('/')}"


def table(catalog: str, schema: str, name: str) -> str:
    return f"`{catalog}`.`{schema}`.`{name}`"


def parse_dataset_list(raw: str, all_datasets: List[str]) -> List[str]:
    """ADF passes the enabled datasets as JSON ['claims','members',...]. Empty = every contract."""
    if not raw or raw.strip().lower() in ("", "[]", "null", "none", "all", "latest"):
        return list(all_datasets)          # ADF cannot send an empty value, so '[]' means "every dataset"
    try:
        v = json.loads(raw)
    except json.JSONDecodeError:
        v = [x.strip() for x in raw.split(",") if x.strip()]
    if not isinstance(v, list):
        raise PipelineError("E003", "datasets parameter must be a JSON list")
    if not v:
        return list(all_datasets)
    return [safe_ident(str(x), "dataset") for x in v]


def jdbc_config(server: str, database: str, secrets_get) -> Dict[str, str]:
    """Build JDBC options. `secrets_get(key)` reads from the Key Vault-backed secret scope.

    Preferred: Microsoft Entra service principal (keys sql-client-id, sql-client-secret).
    Fallback : SQL login (keys sql-user, sql-password).  No credential ever appears in code.
    """
    base = (f"jdbc:sqlserver://{server}:1433;database={database};encrypt=true;"
            "trustServerCertificate=false;hostNameInCertificate=*.database.windows.net;loginTimeout=30;")

    def _try(key):
        try:
            v = secrets_get(key)
            return v if v else None
        except Exception:
            return None

    cid, csec = _try("sql-client-id"), _try("sql-client-secret")
    if cid and csec:
        return {"url": base + "authentication=ActiveDirectoryServicePrincipal;", "user": cid, "password": csec,
                "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"}
    user, pwd = _try("sql-user"), _try("sql-password")
    if user and pwd:
        return {"url": base, "user": user, "password": pwd, "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"}
    raise PipelineError("E003", "no SQL credentials in the secret scope (need sql-client-id/sql-client-secret or sql-user/sql-password)")
