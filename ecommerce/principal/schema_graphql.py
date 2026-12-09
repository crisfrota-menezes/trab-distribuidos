import strawberry
import asyncio
from principal.cliente_graphql import consultar_produtos_graphql
from typing import AsyncGenerator


@strawberry.type
class Produto:
    produto_id: int
    nome: str
    valor: float
    quantidade: int


@strawberry.input
class ProdutoPedidoInput:
    produto_id: int
    quantidade: int


@strawberry.type
class RespostaPedido:
    status: str
    pedido_id: int
    mensagem: str


@strawberry.type
class RespostaPromocao:
    status: str
    mensagem: str


@strawberry.type
class NotificacaoPedido:
    pedido_id: int
    status: str
    mensagem: str
    checkout_url: str | None = None


@strawberry.type
class NotificacaoPromocao:
    produto_id: int
    nome: str
    categoria: str
    valor_original: float
    valor_promocional: float
    desconto_percentual: int
    timestamp: str


@strawberry.type
class Query:
    @strawberry.field
    async def produtos(self) -> list[Produto]:
        dados = await asyncio.to_thread(
            consultar_produtos_graphql
        )

        return [
            Produto(
                produto_id=p["produto_id"],
                nome=p["nome"],
                valor=p["valor"],
                quantidade=p["quantidade"]
            )
            for p in dados
        ]


@strawberry.type
class Mutation:
    @strawberry.mutation
    async def criar_pedido(
        self,
        produtos: list[ProdutoPedidoInput]
    ) -> RespostaPedido:

        from principal.servico_principal import processar_criacao_pedido

        dados_produtos = [
            {
                "produto_id": p.produto_id,
                "quantidade": p.quantidade
            }
            for p in produtos
        ]

        resultado = await asyncio.to_thread(
            processar_criacao_pedido,
            dados_produtos
        )

        return RespostaPedido(
            status=resultado["status"],
            pedido_id=resultado["pedido_id"],
            mensagem=resultado["mensagem"]
        )
    
    @strawberry.mutation
    async def inscrever_promocao(
        self,
        email: str,
        categorias: list[str]
    ) -> RespostaPromocao:

        from principal.servico_principal import processar_inscricao_promocao

        resultado = await asyncio.to_thread(
            processar_inscricao_promocao,
            email,
            categorias
        )

        return RespostaPromocao(
            status=resultado["status"],
            mensagem=resultado["mensagem"]
        )
    
    @strawberry.mutation
    async def cancelar_promocao(
        self,
        email: str
    ) -> RespostaPromocao:

        from principal.servico_principal import processar_cancelamento_promocao

        resultado = await asyncio.to_thread(
            processar_cancelamento_promocao,
            email
        )

        return RespostaPromocao(
            status=resultado["status"],
            mensagem=resultado["mensagem"]
        )
    
    @strawberry.mutation
    async def excluir_pedido(
        self,
        pedido_id: int
    ) -> RespostaPedido:

        from principal.servico_principal import processar_exclusao_pedido

        resultado = await asyncio.to_thread(
            processar_exclusao_pedido,
            pedido_id
        )

        return RespostaPedido(
            status=resultado["status"],
            pedido_id=resultado["pedido_id"],
            mensagem=resultado["mensagem"]
        )


@strawberry.type
class Subscription:
    @strawberry.subscription
    async def notificacoes_pedido(
        self,
        pedido_id: int
    ) -> AsyncGenerator[NotificacaoPedido, None]:

        from principal.servico_principal import (
            registrar_subscription,
            remover_subscription
        )

        fila, estado_atual = registrar_subscription(pedido_id)

        try:
            yield NotificacaoPedido(
                pedido_id=pedido_id,
                status=estado_atual["status"],
                mensagem=estado_atual["mensagem"],
                checkout_url=estado_atual.get("checkout_url")
            )

            if estado_atual["status"] in ["enviado", "excluido"]:
                return

            while True:
                dados = await fila.get()

                yield NotificacaoPedido(
                    pedido_id=pedido_id,
                    status=dados["status"],
                    mensagem=dados["mensagem"],
                    checkout_url=dados.get("checkout_url")
                )

                if dados["status"] in ["enviado", "excluido"]:
                    break

        finally:
            remover_subscription(pedido_id, fila)

    @strawberry.subscription
    async def notificacoes_promocao(
        self, email: str
    ) -> AsyncGenerator[NotificacaoPromocao, None]:

        from principal.servico_principal import (
            registrar_subscription_promocao,
            remover_subscription_promocao
        )

        email = email.strip().lower()

        fila = registrar_subscription_promocao(email)

        try:
            while True:
                dados = await fila.get()

                yield NotificacaoPromocao(
                    produto_id=dados["produto_id"],
                    nome=dados["nome"],
                    categoria=dados["categoria"],
                    valor_original=dados["valor_original"],
                    valor_promocional=dados["valor_promocional"],
                    desconto_percentual=dados["desconto_percentual"],
                    timestamp=dados["timestamp"]
                )

        finally:
            remover_subscription_promocao(
                email, fila
            )


schema = strawberry.Schema(
    query=Query,
    mutation=Mutation,
    subscription=Subscription
)