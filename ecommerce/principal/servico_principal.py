import os
import sys
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import uvicorn
import threading
import asyncio
from strawberry.fastapi import GraphQLRouter
from strawberry.subscriptions import GRAPHQL_TRANSPORT_WS_PROTOCOL

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
ROOT_DIR = os.path.dirname(BASE_DIR)

if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import shared.auxi as auxi
import shared.rabbitmq as rmq
from principal.schema_graphql import schema

FILA_PRINCIPAL = "fila_principal"
FILA_PRINCIPAL_PROMOCOES = "fila_principal_promocoes"

CHAVE_PRIVADA = os.path.join(BASE_DIR, "chaves", "privada.pem")

CHAVE_PUBLICA_ESTOQUE = os.path.join(BASE_DIR, "chaves", "publicas", "estoque.pem")
CHAVE_PUBLICA_PAGAMENTO = os.path.join(BASE_DIR, "chaves", "publicas", "pagamento.pem")
CHAVE_PUBLICA_ENTREGA = os.path.join(BASE_DIR, "chaves", "publicas", "entrega.pem")
CHAVE_PUBLICA_PROMOCAO = os.path.join(BASE_DIR, "chaves", "publicas", "promocao.pem")

CATEGORIAS_VALIDAS = (
    "Ultra",
    "Punch",
    "Tradicionais"
)

conexoes_subscription: dict[int, list[asyncio.Queue]] = {}
conexoes_subscription_promocoes: dict[str, list[asyncio.Queue]] = {}
loop_principal: asyncio.AbstractEventLoop = None 
pedidos = {}
produtos = []
proximo_pedido_id = 1
lock = threading.Lock()
evento_produtos = threading.Event()
evento_consumidor_pronto = threading.Event()
evento_consumidor_promocoes_pronto = threading.Event()

app = FastAPI()

graphql_app = GraphQLRouter(
    schema,
    subscription_protocols=[
        GRAPHQL_TRANSPORT_WS_PROTOCOL
    ],
    allowed_origins=[
        "http://localhost:5500",
        "http://127.0.0.1:5500"
    ]
)

app.include_router(
    graphql_app,
    prefix="/graphql"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

def registrar_subscription(
    pedido_id: int
) -> tuple[asyncio.Queue, dict]:

    fila = asyncio.Queue()

    with lock:
        pedido = pedidos.get(pedido_id)

        if pedido is None:
            raise ValueError("Pedido não encontrado.")

        estado_atual = {
            "status": pedido.get("status", "criado"),
            "mensagem": pedido.get(
                "mensagem",
                "Pedido em processamento."
            ),
            "checkout_url": pedido.get("checkout_url")
        }

        conexoes_subscription.setdefault(
            pedido_id, []
        ).append(fila)

        print(
            f"[Subscription] Conexão registrada: pedido {pedido_id}. "
            f"Total de conexões: "
            f"{len(conexoes_subscription[pedido_id])}"
        )

    return fila, estado_atual

def remover_subscription(
    pedido_id: int,
    fila: asyncio.Queue
):
    with lock:
        filas = conexoes_subscription.get(pedido_id)

        if filas is None:
            return

        if fila in filas:
            filas.remove(fila)

        if not filas:
            conexoes_subscription.pop(pedido_id, None)

        print(
            f"[Subscription] Conexão removida: pedido {pedido_id}. "
            f"Total de conexões: {len(filas)}"
        )

def registrar_subscription_promocao(email: str):
    if not isinstance(email, str) or not email.strip():
        raise ValueError("E-mail inválido.")

    email = email.strip().lower()

    fila = asyncio.Queue()

    with lock:
        conexoes_subscription_promocoes.setdefault(
            email, []
        ).append(fila)

        total = len(
            conexoes_subscription_promocoes[email]
        )

    print(
        f"[Subscription Promoções] Conexão registrada: "
        f"{email}. Total de conexões: {total}"
    )

    return fila

def remover_subscription_promocao(
    email: str, fila: asyncio.Queue
):
    email = email.strip().lower()

    with lock:
        filas = conexoes_subscription_promocoes.get(
            email
        )

        if filas is None:
            return

        if fila in filas:
            filas.remove(fila)

        total = len(filas)

        if not filas:
            conexoes_subscription_promocoes.pop(
                email, None
            )

    print(
        f"[Subscription Promoções] Conexão removida: "
        f"{email}. Total de conexões: {total}"
    )

def notificar_promocao(dados: dict):
    destinatarios = dados.get("destinatarios", [])

    notificacao = {
        chave: valor
        for chave, valor in dados.items()
        if chave != "destinatarios"
    }

    filas_destino = []

    with lock:
        for email in set(destinatarios):
            filas = conexoes_subscription_promocoes.get(
                email, []
            )

            filas_destino.extend(filas)

    if loop_principal and loop_principal.is_running():
        for fila in filas_destino:
            loop_principal.call_soon_threadsafe(
                fila.put_nowait,
                notificacao.copy()
            )

    print(
        f"[Notificação Promoção] "
        f"Categoria: {dados['categoria']} | "
        f"Conexões notificadas: {len(filas_destino)}"
    )

def notifica_cliente(pedido_id: int, dados_evento: dict):
    with lock:
        if pedido_id in pedidos:
            pedidos[pedido_id]["status"] = dados_evento["status"]
            pedidos[pedido_id]["mensagem"] = dados_evento["mensagem"]
            pedidos[pedido_id]["checkout_url"] = dados_evento.get(
                "checkout_url"
            )

        filas_subscription = conexoes_subscription.get(
            pedido_id, []
        ).copy()

    if loop_principal and loop_principal.is_running():
        for fila in filas_subscription:
            loop_principal.call_soon_threadsafe(
                fila.put_nowait,
                dados_evento.copy()
            )

    print(
        f"[Notificação] Pedido {pedido_id} | "
        f"Status: {dados_evento.get('status')} | "
        f"Subscriptions: {len(filas_subscription)}"
    )

def processar_evento(canal, evento, chave_privada):
    global produtos

    tipo = evento["tipo"]
    dados = evento["dados"]
    pedido_id = dados.get("pedido_id")

    match tipo:

        case "produto.lista":
            with lock:
                produtos = dados["produtos"]
            evento_produtos.set()

        case "pedido.estoque_ok":
            with lock:
                if pedido_id in pedidos:
                    pedidos[pedido_id]["status"] = "estoque_ok"
            
            notifica_cliente(pedido_id, {"status": "estoque_ok", "mensagem": "Estoque reservado!"})

        case "estoque.indisponivel":
            with lock:
                if pedido_id in pedidos:
                    pedidos[pedido_id]["status"] = "excluido"
            
            notifica_cliente(pedido_id, {"status": "excluido", "mensagem": "Estoque indisponível! Pedido cancelado."})

        case "pagamento.aguardando":
            checkout_url = dados.get("checkout_url")
            with lock:
                if pedido_id in pedidos:
                    pedidos[pedido_id]["status"] = "pagamento_aguardando"
                    pedidos[pedido_id]["checkout_url"] = checkout_url
            
            notifica_cliente(pedido_id, {
                "status": "pagamento_aguardando",
                "mensagem": "Aguardando pagamento no checkout...",
                "checkout_url": checkout_url
            })

        case "pagamento.aprovado":
            with lock:
                if pedido_id in pedidos:
                    pedidos[pedido_id]["status"] = "pagamento_aprovado"
            
            notifica_cliente(pedido_id, {"status": "pagamento_aprovado", "mensagem": "Pagamento aprovado!"})

        case "pagamento.recusado":
            with lock:
                if pedido_id in pedidos:
                    pedidos[pedido_id]["status"] = "excluido"

            notifica_cliente(pedido_id, {"status": "excluido", "mensagem": "Pagamento recusado! Pedido cancelado."})

            evento_exclusao = auxi.criar_evento("pedido.excluido", {"pedido_id": pedido_id, "produtos": dados.get("produtos", [])})
            rmq.publicar_evento(canal, rmq.EXCHANGE_ECOMMERCE, evento_exclusao, chave_privada)                

        case "pedido.enviado":
            with lock:
                if pedido_id in pedidos:
                    pedidos[pedido_id]["status"] = "enviado"

            notifica_cliente(pedido_id, {"status": "enviado", "mensagem": "Pedido faturado e enviado para entrega!"})

        case _:
            print(f"\nEvento não esperado pelo Principal: {tipo}")

def receber_evento(canal, metodo, propriedades, corpo, chave_privada, chaves_publicas):
    evento = auxi.json_para_evento(corpo)

    tipo = evento["tipo"]

    #Descobre qual chave publica usar
    match tipo:
        case "produto.lista":
            chave_publica = chaves_publicas["estoque"]

        case "pedido.estoque_ok":
            chave_publica = chaves_publicas["estoque"]

        case "estoque.indisponivel":
            chave_publica = chaves_publicas["estoque"]

        case "pagamento.aguardando":
            chave_publica = chaves_publicas["pagamento"]

        case "pagamento.aprovado":
            chave_publica = chaves_publicas["pagamento"]

        case "pagamento.recusado":
            chave_publica = chaves_publicas["pagamento"]

        case "pedido.enviado":
            chave_publica = chaves_publicas["entrega"]

        case _:
            print("\nEvento não esperado pelo Principal.")
            canal.basic_ack(delivery_tag=metodo.delivery_tag)
            return

    assinatura_valida = auxi.verificar_assinatura(evento, chave_publica)

    if not assinatura_valida:
        canal.basic_ack(delivery_tag=metodo.delivery_tag)

        return

    processar_evento(canal, evento, chave_privada)

    canal.basic_ack(delivery_tag=metodo.delivery_tag)

def processar_evento_promocao(evento):
    dados = evento["dados"].copy()

    dados["timestamp"] = evento["timestamp"]

    print("\n[Principal] Nova promoção recebida!")
    print(f"Produto ID: {dados['produto_id']}")
    print(f"Produto: {dados['nome']}")
    print(f"Categoria: {dados['categoria']}")
    print(f"Valor original: R$ {dados['valor_original']:.2f}")
    print(f"Valor promocional: R$ {dados['valor_promocional']:.2f}")
    print(f"Desconto: {dados['desconto_percentual']}%")

    notificar_promocao(dados)

def receber_evento_promocao(
    canal, metodo, propriedades, corpo,
    chave_publica_promocao
):
    try:
        evento = auxi.json_para_evento(corpo)

        if not auxi.verificar_assinatura(
            evento, chave_publica_promocao
        ):
            print("[Promoções] Assinatura inválida.")
            return

        if evento["tipo"] != "promocao.criada":
            print("[Promoções] Evento desconhecido.")
            return

        print("\n[Promoções] Assinatura válida.")

        processar_evento_promocao(evento)

    except Exception as e:
        print(f"Erro ao processar promoção: {e}")

    finally:
        canal.basic_ack(
            delivery_tag=metodo.delivery_tag
        )

def iniciar_consumidor_promocoes(chave_publica_promocao):
    conexao, canal = rmq.criar_canal()

    canal.queue_declare(
        queue=FILA_PRINCIPAL_PROMOCOES,
        durable=True
    )

    canal.queue_bind(
        exchange=rmq.EXCHANGE_PROMOCAO,
        queue=FILA_PRINCIPAL_PROMOCOES,
        routing_key="promocao.categoria.*"
    )

    canal.basic_qos(prefetch_count=1)

    canal.basic_consume(
        queue=FILA_PRINCIPAL_PROMOCOES,
        on_message_callback=lambda ch, method, properties, body:
            receber_evento_promocao(
                ch,
                method,
                properties,
                body,
                chave_publica_promocao
            ),
        auto_ack=False
    )

    print("[Principal] Consumidor de promoções iniciado.")

    evento_consumidor_promocoes_pronto.set()

    try:
        canal.start_consuming()

    finally:
        if conexao.is_open:
            conexao.close()

def iniciar_consumidor(chave_privada, chaves_publicas):
    conexao, canal = rmq.criar_canal()

    canal.queue_declare(queue=FILA_PRINCIPAL, durable=True)

    canal.queue_bind(exchange=rmq.EXCHANGE_ECOMMERCE, queue=FILA_PRINCIPAL, routing_key="produto.lista")
    canal.queue_bind(exchange=rmq.EXCHANGE_ECOMMERCE, queue=FILA_PRINCIPAL, routing_key="pedido.estoque_ok")
    canal.queue_bind(exchange=rmq.EXCHANGE_ECOMMERCE, queue=FILA_PRINCIPAL, routing_key="estoque.indisponivel")

    canal.queue_bind(exchange=rmq.EXCHANGE_ECOMMERCE, queue=FILA_PRINCIPAL, routing_key="pagamento.aguardando")
    canal.queue_bind(exchange=rmq.EXCHANGE_ECOMMERCE, queue=FILA_PRINCIPAL, routing_key="pagamento.aprovado")
    canal.queue_bind(exchange=rmq.EXCHANGE_ECOMMERCE, queue=FILA_PRINCIPAL, routing_key="pagamento.recusado")

    canal.queue_bind(exchange=rmq.EXCHANGE_ECOMMERCE, queue=FILA_PRINCIPAL, routing_key="pedido.enviado")

    canal.basic_qos(prefetch_count=1)

    canal.basic_consume(queue=FILA_PRINCIPAL, on_message_callback=lambda ch, method, properties, body:
                        receber_evento(ch, method, properties, body, chave_privada, chaves_publicas),
                        auto_ack=False)

    evento_consumidor_pronto.set()

    canal.start_consuming()

def processar_criacao_pedido(produtos: list):
    if not produtos:
        raise HTTPException(
            status_code=400,
            detail="O pedido não possui produtos."
        )

    if any(p["quantidade"] <= 0 for p in produtos):
        raise HTTPException(
            status_code=400,
            detail="A quantidade deve ser maior que zero."
        )

    global proximo_pedido_id

    with lock:
        pedido_id = proximo_pedido_id
        proximo_pedido_id += 1

        pedido = {
            "pedido_id": pedido_id,
            "produtos": produtos,
            "status": "criado",
            "mensagem": "Pedido criado e enviado para processamento."
        }

        pedidos[pedido_id] = pedido

    evento = auxi.criar_evento("pedido.criado", pedido)
    conexao = None

    try:
        chave_privada = auxi.carregar_chave_privada(CHAVE_PRIVADA)

        conexao, canal = rmq.criar_canal()

        rmq.publicar_evento(
            canal,
            rmq.EXCHANGE_ECOMMERCE,
            evento,
            chave_privada
        )

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Erro ao publicar pedido: {str(e)}"
        )

    finally:
        if conexao is not None and conexao.is_open:
            conexao.close()

    return {
        "status": "sucesso",
        "pedido_id": pedido_id,
        "mensagem": "Pedido criado e enviado para processamento."
    }

def processar_exclusao_pedido(pedido_id: int):
    with lock:
        pedido = pedidos.get(pedido_id)
        if not pedido:
            raise HTTPException(status_code=404, detail="Pedido não encontrado.")

        status_atual = pedido.get("status")
        if status_atual in ["pagamento_aprovado", "enviado"]:
            raise HTTPException(
                status_code=400,
                detail="Não é possível cancelar um pedido que já foi pago ou enviado."
            )

        if status_atual == "excluido":
            raise HTTPException(
                status_code=400,
                detail="Este pedido já está cancelado/excluído."
            )

        pedido["status"] = "excluido"
        produtos_pedido = pedido.get("produtos", [])

    notifica_cliente(pedido_id, {
        "status": "excluido",
        "mensagem": "Pedido cancelado pelo cliente."
    })

    chave_privada = auxi.carregar_chave_privada(CHAVE_PRIVADA)
    evento = auxi.criar_evento("pedido.excluido", {
        "pedido_id": pedido_id,
        "produtos": produtos_pedido
    })

    try:
        conexao, canal = rmq.criar_canal()
        rmq.publicar_evento(canal, rmq.EXCHANGE_ECOMMERCE, evento, chave_privada)
        conexao.close()
    except Exception as e:
        print(f"Erro ao publicar pedido.excluido no RabbitMQ: {e}")
        raise HTTPException(status_code=500, detail=f"Erro ao publicar evento no barramento: {str(e)}")

    return {
        "status": "sucesso",
        "pedido_id": pedido_id,
        "mensagem": "Pedido cancelado com sucesso."
    }

def processar_inscricao_promocao(email: str, categorias: list):
    if not isinstance(email, str) or not email.strip():
        raise HTTPException(
            status_code=400,
            detail="O e-mail é obrigatório."
        )

    email = email.strip().lower()

    if not isinstance(categorias, list) or not categorias:
        raise HTTPException(
            status_code=400,
            detail="Informe pelo menos uma categoria."
        )

    for categoria in categorias:
        if categoria not in CATEGORIAS_VALIDAS:
            raise HTTPException(
                status_code=400,
                detail=f"Categoria inválida: {categoria}"
            )

    categorias = list(dict.fromkeys(categorias))

    conteudo = {
        "email": email,
        "categorias": categorias
    }

    evento = auxi.criar_evento(
        "interesse.promocao", conteudo
    )

    conexao = None

    try:
        chave_privada = auxi.carregar_chave_privada(
            CHAVE_PRIVADA
        )

        conexao, canal = rmq.criar_canal()

        rmq.publicar_evento(
            canal,
            rmq.EXCHANGE_PROMOCAO,
            evento,
            chave_privada,
            routing_key="interesse.promocao"
        )

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Erro no RabbitMQ: {str(e)}"
        )

    finally:
        if conexao is not None and conexao.is_open:
            conexao.close()

    return {
        "status": "sucesso",
        "mensagem": "Inscrição realizada com sucesso."
    }

def processar_cancelamento_promocao(email: str):
    if not isinstance(email, str) or not email.strip():
        raise HTTPException(
            status_code=400,
            detail="O e-mail é obrigatório para cancelar a inscrição."
        )

    email = email.strip().lower()

    conteudo = {
        "email": email
    }

    evento = auxi.criar_evento(
        "inscricao.cancelada", conteudo
    )

    conexao = None

    try:
        chave_privada = auxi.carregar_chave_privada(
            CHAVE_PRIVADA
        )

        conexao, canal = rmq.criar_canal()

        rmq.publicar_evento(
            canal,
            rmq.EXCHANGE_PROMOCAO,
            evento,
            chave_privada,
            routing_key="inscricao.cancelada"
        )

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Erro no RabbitMQ: {str(e)}"
        )

    finally:
        if conexao is not None and conexao.is_open:
            conexao.close()

    return {
        "status": "sucesso",
        "mensagem": "Inscrição cancelada com sucesso."
    }

@app.on_event("startup")
async def startup_event():
    global loop_principal

    loop_principal = asyncio.get_running_loop()

    await asyncio.to_thread(iniciar)

def iniciar():
    conexao, canal = rmq.criar_canal()

    print("Conexão com RabbitMQ estabelecida.")

    try:
        chave_privada = auxi.carregar_chave_privada(
            CHAVE_PRIVADA
        )

        chave_publica_estoque = auxi.carregar_chave_publica(
            CHAVE_PUBLICA_ESTOQUE
        )

        chave_publica_pagamento = auxi.carregar_chave_publica(
            CHAVE_PUBLICA_PAGAMENTO
        )

        chave_publica_entrega = auxi.carregar_chave_publica(
            CHAVE_PUBLICA_ENTREGA
        )

        chave_publica_promocao = auxi.carregar_chave_publica(
            CHAVE_PUBLICA_PROMOCAO
        )

        chaves_publicas = {
            "estoque": chave_publica_estoque,
            "pagamento": chave_publica_pagamento,
            "entrega": chave_publica_entrega
        }

        thread_consumidor = threading.Thread(
            target=iniciar_consumidor,
            args=(chave_privada, chaves_publicas),
            daemon=True
        )

        thread_consumidor_promocoes = threading.Thread(
            target=iniciar_consumidor_promocoes,
            args=(chave_publica_promocao,),
            daemon=True
        )

        thread_consumidor.start()
        thread_consumidor_promocoes.start()

        if not evento_consumidor_pronto.wait(timeout=10):
            raise RuntimeError(
                "Não foi possível iniciar o consumidor de pedidos."
            )

        if not evento_consumidor_promocoes_pronto.wait(timeout=10):
            raise RuntimeError(
                "Não foi possível iniciar o consumidor de promoções."
            )

    finally:
        if conexao.is_open:
            conexao.close()

if __name__ == "__main__":
    uvicorn.run(
        "principal.servico_principal:app",
        host="127.0.0.1",
        port=8000
    )