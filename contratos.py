"""Aula 3 - Contratos de eventos: carrega os JSON Schemas e valida eventos.

O contrato e um ARTEFATO versionado (pasta contratos/), nao um comentario no codigo:
  cabecalho.v1.json              campos comuns a todo evento
  <tipo>.v<N>.json              payload de cada evento, por versao

Uso como biblioteca:
  from contratos import validar, ContratoInvalido
  validar(evento)               levanta ContratoInvalido com a lista de problemas
"""
import json
import re
from functools import lru_cache
from pathlib import Path

from jsonschema import Draft202012Validator

PASTA = Path(__file__).parent / "contratos"


class ContratoInvalido(Exception):
    """O evento nao respeita o contrato (cabecalho, versao ou payload)."""


def snake(nome: str) -> str:
    return re.sub(r"(?<!^)(?=[A-Z])", "_", nome).lower()  # PedidoCriado -> pedido_criado


@lru_cache(maxsize=None)
def _validador(arquivo: str) -> Draft202012Validator:
    esquema = json.loads((PASTA / arquivo).read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(esquema)
    return Draft202012Validator(esquema)


def _problemas(validador: Draft202012Validator, instancia, prefixo: str) -> list[str]:
    erros = sorted(validador.iter_errors(instancia), key=lambda e: list(e.path))
    return [f"{prefixo}{'.'.join(str(p) for p in e.path) or '(raiz)'}: {e.message}" for e in erros]


def validar(evento: dict) -> None:
    if not isinstance(evento, dict):
        raise ContratoInvalido("o evento nao e um objeto JSON")

    problemas = _problemas(_validador("cabecalho.v1.json"), evento, "cabecalho.")
    if problemas:
        raise ContratoInvalido("; ".join(problemas))

    arquivo = f"{snake(evento['event_type'])}.v{evento['event_version']}.json"
    if not (PASTA / arquivo).exists():
        raise ContratoInvalido(
            f"contrato desconhecido: {evento['event_type']} v{evento['event_version']}"
        )
    problemas = _problemas(_validador(arquivo), evento["payload"], "payload.")
    if problemas:
        raise ContratoInvalido("; ".join(problemas))
