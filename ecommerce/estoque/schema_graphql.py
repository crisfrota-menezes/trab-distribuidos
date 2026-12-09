import strawberry


@strawberry.type
class Produto:
    produto_id: int
    nome: str
    valor: float
    quantidade: int

@strawberry.type
class Query:

    @strawberry.field
    def produtos(self) -> list[Produto]:
        from estoque.servico_estoque import listar_produtos

        dados = listar_produtos()

        return [
            Produto(
                produto_id=p["produto_id"],
                nome=p["nome"],
                valor=p["valor"],
                quantidade=p["quantidade"]
            )
            for p in dados
            if p["quantidade"] > 0
        ]

schema = strawberry.Schema(query=Query)