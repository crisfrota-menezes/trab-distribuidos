import os
import sys
import random
import json
import requests
import threading

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
ROOT_DIR = os.path.dirname(BASE_DIR)
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import shared.auxi as auxi
import shared.rabbitmq as rmq

CHAVE_PRIVADA = os.path.join(BASE_DIR, 'chaves', 'privada.pem')
CHAVE_PUBLICA_PRINCIPAL = os.path.join(
    BASE_DIR, "chaves", "publicas", "principal.pem"
)
JSON_PATH = os.path.join(BASE_DIR, 'promocoes.json')
URL_ESTOQUE = "http://127.0.0.1:8001/graphql"

CATEGORIAS_VALIDAS = (
    "Ultra",
    "Punch",
    "Tradicionais"
)

DESCONTOS = {
    "Ultra": 0.10,
    "Punch": 0.20,
    "Tradicionais": 0.30
}

def consulta_produtos():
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

    try:
        response = requests.post(
            URL_ESTOQUE,
            json={"query": query},
            timeout=5
        )

        response.raise_for_status()

        resultado = response.json()

        if resultado.get("errors"):
            raise RuntimeError(resultado["errors"])

        lista_produtos = resultado["data"]["produtos"]

        return {
            p["produtoId"]: {
                "produto_id": p["produtoId"],
                "nome": p["nome"],
                "valor": p["valor"],
                "quantidade": p["quantidade"]
            }
            for p in lista_produtos
            if p["quantidade"] > 0
        }

    except Exception as error:
        print(
            f"Não foi possível obter os produtos "
            f"do estoque: {error}"
        )

        return {}

def carregar_interessados() -> dict:
    dados = {}

    if os.path.exists(JSON_PATH):
        with open(JSON_PATH, "r", encoding="utf-8") as f:
            dados = json.load(f)

    resultado = {}

    for categoria in CATEGORIAS_VALIDAS:
        emails = dados.get(categoria, [])

        resultado[categoria] = list(dict.fromkeys(
            email.strip().lower()
            for email in emails
            if isinstance(email, str) and email.strip()
        ))

    return resultado

def salvar_interessados(interessados: dict):
    with open(JSON_PATH, 'w', encoding="utf-8") as f:
        json.dump(interessados, f, indent=4, ensure_ascii=False)

interessados = carregar_interessados()
lock_interessados = threading.Lock()

def registrar_interesse(email: str, categorias: list):
    if not isinstance(email, str) or not email.strip():
        raise ValueError("E-mail inválido.")

    email = email.strip().lower()

    if not isinstance(categorias, list) or not categorias:
        raise ValueError("Nenhuma categoria informada.")

    for categoria in categorias:
        if categoria not in CATEGORIAS_VALIDAS:
            raise ValueError(f"Categoria inválida: {categoria}")

    categorias = list(dict.fromkeys(categorias))

    with lock_interessados:
        for categoria in CATEGORIAS_VALIDAS:
            if categoria in categorias:
                if email not in interessados[categoria]:
                    interessados[categoria].append(email)
            elif email in interessados[categoria]:
                interessados[categoria].remove(email)

        salvar_interessados(interessados)

    print(f"Interesse registrado: {email}")
    print(f"Categorias: {categorias}")

def cancelar_interesse(email: str):
    if not isinstance(email, str) or not email.strip():
        raise ValueError("E-mail inválido.")

    email = email.strip().lower()

    categorias_removidas = []

    with lock_interessados:
        for categoria in CATEGORIAS_VALIDAS:
            if email in interessados[categoria]:
                interessados[categoria].remove(email)

                categorias_removidas.append(categoria)

        if categorias_removidas:
            salvar_interessados(interessados)

    if categorias_removidas:
        print(f"Inscrição cancelada: {email}")
        print(f"Categorias removidas: {categorias_removidas}")

    else:
        print(f"Nenhuma inscrição encontrada para: {email}")

def identificar_categoria(nome: str):
    nome = nome.lower()

    if "ultra" in nome:
        return "Ultra"

    if "punch" in nome:
        return "Punch"

    if "tradicional" in nome or "mango" in nome:
        return "Tradicionais"

    return None

def gerar_promocao(canal, chave_privada):
    while True:
        produtos = consulta_produtos()

        if not produtos:
            print("Nenhum produto disponível para promoção.")
            canal.connection.sleep(10)
            continue

        produtos_por_categoria = {
            categoria: []
            for categoria in CATEGORIAS_VALIDAS
        }

        for produto in produtos.values():
            categoria = identificar_categoria(
                produto["nome"]
            )

            if categoria is not None:
                produtos_por_categoria[categoria].append(
                    produto
                )

        categorias_disponiveis = [
            categoria
            for categoria, itens
            in produtos_por_categoria.items()
            if itens
        ]

        if not categorias_disponiveis:
            print("Nenhuma categoria disponível.")
            canal.connection.sleep(10)
            continue

        categoria = random.choice(
            categorias_disponiveis
        )

        item = random.choice(
            produtos_por_categoria[categoria]
        )

        desconto = DESCONTOS[categoria]

        valor_original = item["valor"]

        valor_promocional = round(
            valor_original * (1 - desconto), 2
        )

        with lock_interessados:
            destinatarios = interessados.get(categoria, []).copy()

        dados = {
            "produto_id": item["produto_id"],
            "nome": item["nome"],
            "categoria": categoria,
            "valor_original": valor_original,
            "valor_promocional": valor_promocional,
            "desconto_percentual": int(
                round(desconto * 100)
            ),
            "destinatarios": destinatarios
        }

        evento = auxi.criar_evento(
            "promocao.criada", dados
        )

        routing_key = f"promocao.categoria.{categoria}"

        rmq.publicar_evento(
            canal,
            rmq.EXCHANGE_PROMOCAO,
            evento,
            chave_privada,
            routing_key
        )

        print("\nNova promoção gerada!")
        print(f"Produto: {dados['nome']}")
        print(f"Categoria: {categoria}")
        print(f"Valor original: R$ {valor_original:.2f}")
        print(f"Valor promocional: R$ {valor_promocional:.2f}")
        print(f"Desconto: {dados['desconto_percentual']}%")
        print(f"Evento publicado: {routing_key}")
        print(f"Total de destinatários: {len(destinatarios)}")

        canal.connection.sleep(10)

def processar_evento_inscricao(
    canal, method, properties, body,
    chave_publica_principal
):
    try:
        evento = auxi.json_para_evento(body)

        if not auxi.verificar_assinatura(
            evento, chave_publica_principal
        ):
            print("Assinatura inválida. Evento descartado.")
            return

        nome_evento = evento["tipo"]
        conteudo = evento["dados"]

        print(f"\nEvento recebido: {nome_evento}")
        print("Assinatura válida.")

        if nome_evento == "interesse.promocao":
            email = conteudo.get("email")
            categorias = conteudo.get("categorias", [])

            registrar_interesse(email, categorias)

        elif nome_evento == "inscricao.cancelada":
            email = conteudo.get("email")

            cancelar_interesse(email)

        else:
            print(f"Evento desconhecido: {nome_evento}")

    except Exception as e:
        print(f"Erro ao processar evento: {e}")

    finally:
        canal.basic_ack(
            delivery_tag=method.delivery_tag
        )

def consumir_promocoes():
    chave_publica_principal = auxi.carregar_chave_publica(
        CHAVE_PUBLICA_PRINCIPAL
    )

    conexao, canal = rmq.criar_canal()

    fila_promocoes = "fila_promocoes"

    canal.queue_declare(
        queue=fila_promocoes,
        durable=True
    )

    canal.queue_bind(
        exchange=rmq.EXCHANGE_PROMOCAO,
        queue=fila_promocoes,
        routing_key="interesse.promocao"
    )

    canal.queue_bind(
        exchange=rmq.EXCHANGE_PROMOCAO,
        queue=fila_promocoes,
        routing_key="inscricao.cancelada"
    )

    canal.basic_qos(prefetch_count=1)

    canal.basic_consume(
        queue=fila_promocoes,
        on_message_callback=lambda ch, method, properties, body:
            processar_evento_inscricao(
                ch,
                method,
                properties,
                body,
                chave_publica_principal
            ),
        auto_ack=False
    )

    print("[Promoções] Aguardando eventos de interesse...")

    canal.start_consuming()

if __name__ == "__main__":
    chave_privada = auxi.carregar_chave_privada(CHAVE_PRIVADA)

    thread_rabbit = threading.Thread(target=consumir_promocoes, daemon=True)
    thread_rabbit.start()

    conexao_p, canal_p = rmq.criar_canal()
    
    try:
        gerar_promocao(canal_p, chave_privada)
    except KeyboardInterrupt:
        print("Parando serviço...")
        conexao_p.close()
    