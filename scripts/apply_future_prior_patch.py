"""Integra prior ao future.py SEM sobrescrever o SQL existente.

Uso (na raiz do repositorio):
  python scripts/apply_future_prior_patch.py

O arquivo promoted_prior_integration.py deve estar na mesma pasta deste script
no primeiro uso, ou ja existir em src/brasileirao_bi/etl/transforms/.
"""

from __future__ import annotations

import ast
from pathlib import Path
import re
import shutil

ROOT = Path(__file__).resolve().parents[1]
FUTURE = ROOT / "src/brasileirao_bi/etl/transforms/future.py"
DEST = ROOT / "src/brasileirao_bi/etl/transforms/promoted_prior_integration.py"
HELPER = Path(__file__).with_name("promoted_prior_integration.py")
MARKER = "# INTEGRACAO_PRIOR_PROMOVIDOS_V1"


def main() -> None:
    if not FUTURE.is_file():
        raise RuntimeError(f"Nao encontrei {FUTURE}")
    original = FUTURE.read_bytes().decode("utf-8")
    newline = "\r\n" if "\r\n" in original else "\n"
    if MARKER in original:
        print("future.py ja possui a integracao. Nenhuma alteracao feita.")
        return

    tree = ast.parse(original)
    funcs = [
        n
        for n in tree.body
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
        and n.name == "create_dim_future_matches_enriched"
    ]
    if len(funcs) != 1:
        raise RuntimeError("Esperado exatamente um create_dim_future_matches_enriched")
    params = {a.arg for a in funcs[0].args.args}
    if not {"client", "source_matches", "target_table"}.issubset(params):
        raise RuntimeError(f"Assinatura inesperada do future.py: {params}")
    if "CURRENT_SEASON" not in original:
        raise RuntimeError("CURRENT_SEASON nao foi localizado no future.py")

    # Inserir a chamada APOS run_query da funcao de geracao de partidas.
    anchor = re.compile(
        r"(?m)^(?P<indent>[ \t]+)run_query\(client,[ \t]*query,[ \t]*target_table\)"
    )
    matches = list(anchor.finditer(original))
    if len(matches) != 1:
        raise RuntimeError(
            "Nao foi possivel encontrar exatamente um "
            "run_query(client, query, target_table). "
            "Nada alterado: precisamos conferir o final de future.py."
        )
    m = matches[0]
    if not (
        funcs[0].lineno <= original[: m.start()].count("\n") + 1 <= funcs[0].end_lineno
    ):
        raise RuntimeError(
            "run_query localizado fora da funcao esperada; nada alterado"
        )

    indent = m.group("indent")
    append_code = (
        f"\n{indent}{MARKER}\n"
        f"{indent}from brasileirao_bi.etl.transforms.promoted_prior_integration "
        f"import apply_dynamic_promoted_prior\n"
        f"{indent}apply_dynamic_promoted_prior(\n"
        f"{indent}    client,\n"
        f"{indent}    source_running=source_matches,\n"
        f"{indent}    target_table=target_table,\n"
        f"{indent}    season=CURRENT_SEASON,\n"
        f"{indent})"
    )
    patched = (
        original[: m.end()] + append_code.replace("\n", newline) + original[m.end() :]
    )
    ast.parse(patched)

    if DEST.exists():
        if HELPER.exists() and DEST.read_bytes() != HELPER.read_bytes():
            raise RuntimeError(
                "Modulo de integracao ja existe com conteudo diferente. Nada alterado."
            )
    elif HELPER.exists():
        shutil.copyfile(HELPER, DEST)
    else:
        raise RuntimeError("Modulo promoted_prior_integration.py nao encontrado.")

    backup = FUTURE.with_suffix(".py.prior-backup")
    if backup.exists():
        raise RuntimeError(f"Backup preexistente: {backup}. Nada alterado.")
    shutil.copyfile(FUTURE, backup)
    FUTURE.write_bytes(patched.encode("utf-8"))
    print(f"Patch integrado em {FUTURE}")
    print(f"Backup local criado: {backup}")
    print("Compare com git diff; nao execute PRD.")


if __name__ == "__main__":
    main()
