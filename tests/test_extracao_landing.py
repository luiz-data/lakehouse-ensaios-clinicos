"""Testa a lógica do notebook com uma API simulada (a API real é inacessível daqui)."""
import ast
import json
import pathlib
import re
import shutil
import sys
from pathlib import Path as _P

NOTEBOOKS = _P(__file__).resolve().parent.parent / "notebooks"
import time
import types
from pathlib import Path

import nbformat
import requests

NB = str(NOTEBOOKS / "01_extracao_landing.ipynb")
TMP = Path("/tmp/teste_nb/landing")


class FakeResp:
    def __init__(self, corpo, status=200):
        self.status_code = status
        self.content = json.dumps(corpo).encode()
        self._corpo = corpo

    def json(self):
        return self._corpo

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")


def estudos(inicio, n):
    return [{"protocolSection": {"identificationModule": {"nctId": f"NCT{inicio + i:08d}"}}} for i in range(n)]


def montar_api(config=None, padrao=None, falha_429=0, status_fixo=None):
    """Simula a API. config: ano -> dict(total, por_pagina, divergir, repetir)."""
    padrao = padrao or {"total": 10, "por_pagina": 1000}
    estado = {"falhas": falha_429, "chamadas": []}

    def fake_get(url, params=None, timeout=None):
        estado["chamadas"].append(dict(params))
        if status_fixo:
            return FakeResp({}, status=status_fixo)
        if estado["falhas"] > 0:
            estado["falhas"] -= 1
            return FakeResp({}, status=429)
        ano = int(re.search(r"RANGE\[(\d{4})-", params["filter.advanced"]).group(1))
        cfg = {**padrao, **(config or {}).get(ano, {})}
        total, por_pagina = cfg["total"], cfg["por_pagina"]
        base_id = ano * 100000
        if "LastUpdatePostDate" in params["filter.advanced"]:
            total, base_id = cfg.get("total_delta", 3), ano * 100000 + 50000
        pos = int(params.get("pageToken", 0))
        n = min(por_pagina, total - pos)
        lista = estudos(base_id + pos, n)
        if cfg.get("repetir") and pos > 0:
            lista = estudos(ano * 100000, n)
        corpo = {"studies": lista}
        if "countTotal" in params:
            corpo["totalCount"] = total + (5 if cfg.get("divergir") or cfg.get("divergir_delta") and "LastUpdatePostDate" in params["filter.advanced"] else 0)
        if pos + n < total:
            corpo["nextPageToken"] = str(pos + n)
        return FakeResp(corpo)

    return fake_get, estado


def executar(fake_get, condicao="type 2 diabetes", ini="2022", fim="2022", modo="completa"):
    """Executa o notebook. Retorna (namespace, exceção final ou None)."""
    nb = nbformat.read(NB, as_version=4)
    codigo = [c.source for c in nb.cells if c.cell_type == "code"]
    for c in codigo:
        ast.parse(c)
    fonte = "\n\n".join(codigo).replace("/Volumes/ensaios_clinicos/landing/landing", str(TMP))
    widgets = {"condicao": condicao, "ano_inicial": ini, "ano_final": fim, "modo": modo}
    dbutils = types.SimpleNamespace(
        widgets=types.SimpleNamespace(text=lambda *a, **k: None, dropdown=lambda *a, **k: None, get=lambda k: widgets[k])
    )
    get_orig, sleep_orig = requests.get, time.sleep
    requests.get = fake_get
    time.sleep = lambda s: None
    ns = {"dbutils": dbutils, "__name__": "teste"}
    erro = None
    try:
        exec(compile(fonte, "notebook", "exec"), ns)
    except Exception as e:  # noqa: BLE001
        erro = e
    finally:
        requests.get, time.sleep = get_orig, sleep_orig
    return ns, erro


def estados(ns):
    return {r["ano"]: r["estado"] for r in ns["resultados"]}


def pastas_gravadas():
    return sorted(str(p.relative_to(TMP)) for p in TMP.rglob("extraido_em=*") if p.is_dir())


falhas = []


def caso(nome, fn):
    shutil.rmtree(TMP, ignore_errors=True)
    try:
        fn()
        print("OK    ", nome)
    except AssertionError as e:
        falhas.append(nome)
        print("FALHOU", nome, "->", e)
    except Exception as e:  # noqa: BLE001
        falhas.append(nome)
        print("ERRO  ", nome, "->", repr(e))


def t_um_ano_tres_paginas():
    get, est = montar_api({2022: {"total": 2500, "por_pagina": 1000}})
    ns, erro = executar(get)
    assert erro is None, erro
    r = ns["resultados"][0]
    assert r["estado"] == "OK" and r["estudos"] == 2500 and r["arquivos"] == 3 and r["confere"] is True
    assert len(sorted(Path(r["pasta"]).glob("pagina_*.json"))) == 3
    c = est["chamadas"]
    assert "countTotal" in c[0] and "pageToken" not in c[0]
    assert "pageToken" in c[1] and "countTotal" not in c[1]
    assert c[1]["filter.advanced"] == c[0]["filter.advanced"]
    assert c[0]["filter.advanced"] == "AREA[StudyFirstPostDate]RANGE[2022-01-01,2022-12-31]"
    assert "condicao=type_2_diabetes/ano=2022/extraido_em=" in r["pasta"]


def t_bytes_crus():
    get, _ = montar_api({2022: {"total": 30, "por_pagina": 10}})
    ns, erro = executar(get)
    assert erro is None, erro
    arqs = sorted(Path(ns["resultados"][0]["pasta"]).glob("pagina_*.json"))
    assert len(arqs) == 3
    # os arquivos têm exatamente os bytes que a API devolveu
    esperado = [json.dumps({"studies": estudos(2022 * 100000 + i * 10, 10), **(
        {"totalCount": 30} if i == 0 else {}), **({"nextPageToken": str((i + 1) * 10)} if i < 2 else {})}).encode()
        for i in range(3)]
    for a, e in zip(arqs, esperado):
        assert a.read_bytes() == e, a.name


def t_intervalo_varios_anos():
    get, est = montar_api()
    ns, erro = executar(get, ini="2020", fim="2025")
    assert erro is None, erro
    assert estados(ns) == {a: "OK" for a in range(2020, 2026)}, estados(ns)
    assert len(pastas_gravadas()) == 6
    anos_chamados = {re.search(r"RANGE\[(\d{4})", c["filter.advanced"]).group(1) for c in est["chamadas"]}
    assert anos_chamados == {str(a) for a in range(2020, 2026)}


def t_falha_isolada():
    get, _ = montar_api({2021: {"total": 1200, "por_pagina": 1000, "divergir": True}})
    ns, erro = executar(get, ini="2020", fim="2022")
    assert isinstance(erro, RuntimeError) and "2021" in str(erro), erro
    assert estados(ns) == {2020: "OK", 2021: "FALHOU", 2022: "OK"}, estados(ns)
    assert not any("ano=2021" in p for p in pastas_gravadas()), "gravou o ano que divergiu"
    assert "nada foi gravado" in ns["resultados"][1]["erro"]


def t_reexecucao_pula():
    get, est = montar_api()
    ns, erro = executar(get, ini="2020", fim="2021")
    assert erro is None
    antes = {p: [a.read_bytes() for a in sorted((TMP / p).glob("*.json"))] for p in pastas_gravadas()}
    chamadas_antes = len(est["chamadas"])
    ns, erro = executar(get, ini="2020", fim="2021")
    assert erro is None, erro  # PULADO não é erro
    assert estados(ns) == {2020: "PULADO", 2021: "PULADO"}
    assert len(est["chamadas"]) == chamadas_antes, "chamou a API para ano já extraído"
    depois = {p: [a.read_bytes() for a in sorted((TMP / p).glob("*.json"))] for p in pastas_gravadas()}
    assert antes == depois, "alterou extração existente"
    # intervalo maior: só o ano novo é extraído
    ns, erro = executar(get, ini="2020", fim="2022")
    assert estados(ns) == {2020: "PULADO", 2021: "PULADO", 2022: "OK"}, estados(ns)


def t_retry_429():
    get, est = montar_api(falha_429=2)
    ns, erro = executar(get)
    assert erro is None, erro
    assert ns["resultados"][0]["estado"] == "OK"
    assert len(est["chamadas"]) == 3


def t_retry_esgota():
    get, _ = montar_api(falha_429=99)
    ns, erro = executar(get)
    assert isinstance(erro, RuntimeError)
    assert "Falhou após" in ns["resultados"][0]["erro"]


def t_4xx_sem_retry_e_segue():
    get, est = montar_api(status_fixo=400)
    ns, erro = executar(get, ini="2020", fim="2022")
    assert isinstance(erro, RuntimeError)
    assert len(est["chamadas"]) == 3, f"{len(est['chamadas'])} chamadas (esperado 1 por ano, sem repetir)"
    assert estados(ns) == {2020: "FALHOU", 2021: "FALHOU", 2022: "FALHOU"}


def t_vazio():
    get, _ = montar_api({2022: {"total": 0, "por_pagina": 1000}})
    ns, erro = executar(get)
    assert isinstance(erro, RuntimeError)
    assert "vazia" in ns["resultados"][0]["erro"]
    assert pastas_gravadas() == []


def t_repetidos():
    get, _ = montar_api({2022: {"total": 1200, "por_pagina": 1000, "repetir": True}})
    ns, erro = executar(get)
    assert isinstance(erro, RuntimeError)
    assert "repetidos" in ns["resultados"][0]["erro"]


def t_falha_na_gravacao_limpa():
    get, _ = montar_api({2022: {"total": 30, "por_pagina": 10}})
    original = pathlib.Path.write_bytes
    contador = {"n": 0}

    def quebrado(self, data):
        contador["n"] += 1
        if contador["n"] == 2:
            raise OSError("disco cheio simulado")
        return original(self, data)

    pathlib.Path.write_bytes = quebrado
    try:
        ns, erro = executar(get)
    finally:
        pathlib.Path.write_bytes = original
    assert isinstance(erro, RuntimeError)
    assert "OSError" in ns["resultados"][0]["erro"]
    assert pastas_gravadas() == [], "deixou extração parcial"


def t_widgets_invalidos():
    get, _ = montar_api()
    casos = [
        dict(ini="1800", fim="2022"),
        dict(ini="2025", fim="2020"),
        dict(ini="2000", fim="2025"),  # 26 anos > MAX_ANOS
        dict(condicao="  "),
    ]
    for kw in casos:
        ns, erro = executar(get, **kw)
        assert isinstance(erro, ValueError), f"aceitou {kw}: {erro!r}"
        assert pastas_gravadas() == []


def t_slug():
    get, _ = montar_api()
    ns, erro = executar(get, condicao="Type 2 Diabetes / Mellitus!")
    assert erro is None, erro
    assert ns["SLUG"] == "type_2_diabetes_mellitus", ns["SLUG"]


def criar_extracao_antiga(ano, data, n=4):
    pasta = TMP / f"condicao=type_2_diabetes/ano={ano}/extraido_em={data}"
    pasta.mkdir(parents=True)
    (pasta / "pagina_0001.json").write_bytes(json.dumps({"studies": estudos(ano * 100000, n)}).encode())


def t_primeira_vez_incremental_vira_completa():
    get, est = montar_api({2022: {"total": 30, "por_pagina": 10}})
    ns, erro = executar(get, modo="incremental")
    assert erro is None, erro
    r = ns["resultados"][0]
    assert r["estado"] == "OK" and r["modo"] == "COMPLETA" and r["desde"] is None and r["estudos"] == 30, r
    assert all("LastUpdatePostDate" not in c["filter.advanced"] for c in est["chamadas"])


def t_incremental_pede_so_alterados():
    criar_extracao_antiga(2022, "2026-12-01")
    get, est = montar_api({2022: {"total": 500, "por_pagina": 1000, "total_delta": 3}})
    ns, erro = executar(get, modo="incremental")
    assert erro is None, erro
    r = ns["resultados"][0]
    assert r["estado"] == "OK" and r["modo"] == "INCREMENTAL" and r["desde"] == "2026-11-30", r
    assert r["estudos"] == 3 and r["total_api"] == 3 and r["confere"] is True
    assert est["chamadas"][0]["filter.advanced"] == (
        "AREA[StudyFirstPostDate]RANGE[2022-01-01,2022-12-31] AND AREA[LastUpdatePostDate]RANGE[2026-11-30,MAX]")
    # a extração antiga continua intacta e a nova entrou em outra pasta
    assert len(pastas_gravadas()) == 2, pastas_gravadas()
    assert len(list((TMP / "condicao=type_2_diabetes/ano=2022/extraido_em=2026-12-01").glob("*.json"))) == 1


def t_incremental_sem_alteracao():
    criar_extracao_antiga(2022, "2026-12-01")
    get, est = montar_api({2022: {"total": 500, "por_pagina": 1000, "total_delta": 0}})
    ns, erro = executar(get, modo="incremental")
    assert erro is None, erro  # sem alteração não é erro
    r = ns["resultados"][0]
    assert r["estado"] == "SEM_ALTERACAO" and r["estudos"] == 0, r
    assert len(pastas_gravadas()) == 1, "gravou pasta vazia"
    assert len(est["chamadas"]) == 1


def t_incremental_usa_a_extracao_mais_recente():
    criar_extracao_antiga(2022, "2026-11-10")
    criar_extracao_antiga(2022, "2026-12-03")
    get, est = montar_api()
    ns, erro = executar(get, modo="incremental")
    assert erro is None, erro
    assert "RANGE[2026-12-02,MAX]" in est["chamadas"][0]["filter.advanced"], est["chamadas"][0]


def t_incremental_pasta_vazia_nao_conta():
    (TMP / "condicao=type_2_diabetes/ano=2022/extraido_em=2026-12-05").mkdir(parents=True)
    get, est = montar_api()
    ns, erro = executar(get, modo="incremental")
    assert erro is None, erro
    assert ns["resultados"][0]["modo"] == "COMPLETA"


def t_completa_ignora_extracoes_anteriores():
    criar_extracao_antiga(2022, "2026-12-01")
    get, est = montar_api({2022: {"total": 20, "por_pagina": 1000}})
    ns, erro = executar(get, modo="completa")
    assert erro is None, erro
    r = ns["resultados"][0]
    assert r["modo"] == "COMPLETA" and r["estudos"] == 20, r
    assert "LastUpdatePostDate" not in est["chamadas"][0]["filter.advanced"]


def t_incremental_divergente_falha_sem_gravar():
    criar_extracao_antiga(2022, "2026-12-01")
    get, _ = montar_api({2022: {"total": 500, "total_delta": 3, "divergir_delta": True}})
    ns, erro = executar(get, modo="incremental")
    assert isinstance(erro, RuntimeError)
    assert ns["resultados"][0]["estado"] == "FALHOU" and "nada foi gravado" in ns["resultados"][0]["erro"]
    assert len(pastas_gravadas()) == 1


def t_incremental_reexecucao_no_mesmo_dia_pula():
    criar_extracao_antiga(2022, "2026-12-01")
    get, est = montar_api()
    ns, erro = executar(get, modo="incremental")
    assert erro is None
    n = len(est["chamadas"])
    ns, erro = executar(get, modo="incremental")
    assert erro is None and ns["resultados"][0]["estado"] == "PULADO"
    assert len(est["chamadas"]) == n


def t_contador_e_controle():
    get, est = montar_api({2022: {"total": 2500, "por_pagina": 1000}}, falha_429=1)
    ns, erro = executar(get)
    assert erro is None, erro
    c = ns["CONTADOR"]
    assert c["chamadas"] == len(est["chamadas"]) == 4 and c["repeticoes"] == 1 and c["bytes"] > 0, c
    arquivos = list((TMP / "_controle").glob("extracao_type_2_diabetes_*.json"))
    assert len(arquivos) == 1, arquivos
    dados = json.loads(arquivos[0].read_text())
    assert dados["api"]["chamadas"] == 4 and dados["modo"] == "completa" and dados["resultados"][0]["estudos"] == 2500
    # o controle não fica dentro das pastas que a Bronze lê
    assert not any("condicao=" in str(p) for p in arquivos)


def t_modo_invalido():
    get, _ = montar_api()
    ns, erro = executar(get, modo="diaria")
    assert isinstance(erro, ValueError) and "Modo inválido" in str(erro), erro
    assert pastas_gravadas() == []



for nome, fn in [
    ("um ano, 3 páginas, parâmetros por chamada", t_um_ano_tres_paginas),
    ("arquivos com os bytes crus da API", t_bytes_crus),
    ("intervalo 2020-2025 extrai 6 pastas", t_intervalo_varios_anos),
    ("falha de um ano não impede os outros", t_falha_isolada),
    ("reexecução pula, não chama API e não altera", t_reexecucao_pula),
    ("retry em 429 e recupera", t_retry_429),
    ("retry esgota e falha", t_retry_esgota),
    ("4xx não repete e laço segue", t_4xx_sem_retry_e_segue),
    ("fatia vazia falha", t_vazio),
    ("ids repetidos falha", t_repetidos),
    ("falha na gravação não deixa extração parcial", t_falha_na_gravacao_limpa),
    ("widgets inválidos falham", t_widgets_invalidos),
    ("slug da condição", t_slug),
    ("incremental sem extração anterior vira completa", t_primeira_vez_incremental_vira_completa),
    ("incremental pede só os alterados desde a última extração menos 1 dia", t_incremental_pede_so_alterados),
    ("incremental sem alteração não grava e não falha", t_incremental_sem_alteracao),
    ("incremental usa a extração mais recente", t_incremental_usa_a_extracao_mais_recente),
    ("pasta vazia não conta como extração anterior", t_incremental_pasta_vazia_nao_conta),
    ("modo completa ignora extrações anteriores", t_completa_ignora_extracoes_anteriores),
    ("incremental divergente falha sem gravar", t_incremental_divergente_falha_sem_gravar),
    ("incremental reexecutado no mesmo dia pula", t_incremental_reexecucao_no_mesmo_dia_pula),
    ("contador de chamadas e arquivo de controle", t_contador_e_controle),
    ("modo inválido falha", t_modo_invalido),
]:
    caso(nome, fn)

shutil.rmtree(TMP, ignore_errors=True)
print("\nFalhas:", falhas if falhas else "nenhuma")
sys.exit(1 if falhas else 0)
