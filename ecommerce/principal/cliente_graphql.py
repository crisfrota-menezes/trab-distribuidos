
import httpx

URL_ESTOQUE = "http://127.0.0.1:8001/graphql"


def consultar_produtos_graphql():
    query = """
        query {
            produtos {
                produtoId
                nome
                valor
                quantidade
            }
        }
    """

    resposta = httpx.post(
        URL_ESTOQUE,
        json={"query": query},
        timeout=5.0
    )

    resposta.raise_for_status()

    resultado = resposta.json()

    if resultado.get("errors"):
        raise RuntimeError(
            f"Erro GraphQL: {resultado['errors']}"
        )

    return [
        {
            "produto_id": p["produtoId"],
            "nome": p["nome"],
            "valor": p["valor"],
            "quantidade": p["quantidade"]
        }
        for p in resultado["data"]["produtos"]
    ]
