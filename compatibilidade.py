"""Aula 3 - Verifica se uma nova versao de contrato quebra quem ja usa a anterior.

Uso:
  python compatibilidade.py contratos/pedido_criado.v1.json contratos/pedido_criado.v2.json
  python compatibilidade.py contratos/pedido_criado.v1.json contratos/exemplos/pedido_criado.v3_quebrado.json

Regras (compatibilidade completa, adequada a um log que pode ser relido):
  - remover campo            quebra consumidores antigos, que dependiam dele
  - novo campo OBRIGATORIO   quebra a releitura de eventos antigos, que nao o tem
  - mudar tipo de um campo   quebra os dois lados
  - remover valor de enum    quebra quem ainda recebe o valor
Adicionar campo OPCIONAL e a mudanca segura (consumidor tolerante ignora o que nao conhece).
"""
import json
import sys


def carregar(caminho: str) -> dict:
    with open(caminho, encoding="utf-8") as f:
        return json.load(f)


def comparar(antigo: dict, novo: dict) -> list[str]:
    problemas = []
    p_ant, p_nov = antigo.get("properties", {}), novo.get("properties", {})

    for campo in p_ant:
        if campo not in p_nov:
            problemas.append(f"campo removido: '{campo}'")
            continue
        t_ant, t_nov = p_ant[campo].get("type"), p_nov[campo].get("type")
        if t_ant != t_nov:
            problemas.append(f"tipo alterado em '{campo}': {t_ant} -> {t_nov}")
        e_ant, e_nov = set(p_ant[campo].get("enum", [])), set(p_nov[campo].get("enum", []))
        if e_ant and (e_ant - e_nov):
            problemas.append(f"valores removidos do enum de '{campo}': {sorted(e_ant - e_nov)}")

    for campo in set(novo.get("required", [])) - set(antigo.get("required", [])):
        problemas.append(f"novo campo obrigatorio: '{campo}'")
    return sorted(problemas)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print(__doc__)
        sys.exit(2)
    problemas = comparar(carregar(sys.argv[1]), carregar(sys.argv[2]))
    if problemas:
        print("INCOMPATIVEL:")
        for p in problemas:
            print(f"  - {p}")
        sys.exit(1)
    print("COMPATIVEL: consumidores antigos e novos convivem.")
