const URL_GRAPHQL = "http://localhost:8000/graphql";
const URL_GRAPHQL_WS = URL_GRAPHQL.replace(/^http/, "ws");

async function executarGraphQL(query, variables = {}) {
    const resposta = await fetch(URL_GRAPHQL, {
        method: "POST",
        headers: {
            "Content-Type": "application/json"
        },
        body: JSON.stringify({
            query: query,
            variables: variables
        })
    });

    if (!resposta.ok) {
        throw new Error(
            `Erro HTTP: ${resposta.status}`
        );
    }

    const resultado = await resposta.json();

    if (resultado.errors?.length > 0) {
        const mensagens = resultado.errors
            .map(erro => erro.message)
            .join("; ");

        throw new Error(mensagens);
    }

    return resultado.data;
}

function executarSubscription(
    query,
    variables,
    onDados,
    onEncerrar = () => {}
) {
    const socket = new WebSocket(
        URL_GRAPHQL_WS,
        "graphql-transport-ws"
    );

    socket.onopen = () => {
        socket.send(JSON.stringify({
            type: "connection_init"
        }));
    };

    socket.onmessage = (event) => {
        try {
            const mensagem = JSON.parse(event.data);

            switch (mensagem.type) {

                case "connection_ack":
                    socket.send(JSON.stringify({
                        id: "1",
                        type: "subscribe",
                        payload: {
                            query: query,
                            variables: variables
                        }
                    }));
                    break;

                case "next":
                    if (mensagem.payload.errors?.length) {
                        console.error(
                            "Erro GraphQL:",
                            mensagem.payload.errors
                        );
                    } else {
                        onDados(mensagem.payload.data);
                    }
                    break;

                case "error":
                    console.error(
                        "Erro na Subscription:",
                        mensagem.payload
                    );
                    socket.close();
                    break;

                case "complete":
                    socket.close();
                    break;

                case "ping":
                    socket.send(JSON.stringify({
                        type: "pong",
                        payload: mensagem.payload
                    }));
                    break;
            }

        } catch (error) {
            console.error(
                "Erro ao processar Subscription:", error
            );
        }
    };

    socket.onerror = (error) => {
        console.error("Erro no WebSocket:", error);
    };

    socket.onclose = () => {
        onEncerrar();
    };

    return socket;
}

let produtosCatalogo = [], pedidoAtual = [], pedidosFinalizados = [];
let produtoSelecionado = null, quantidadeSelecionada = 1;
const conexoesSubscription = {};
let conexaoSubscriptionPromocao = null;
let emailSubscriptionPromocao = null;

const CHAVE_EMAIL_PROMOCAO = "monster_email_promocao";

const STATUS_MAP = {
    "criado": { dot: "aguardando", label: "Aguardando Processamento", css: "status-aguardando" },
    "estoque_ok": { dot: "estoque-ok", label: "Estoque Confirmado", css: "status-estoque-ok" },
    "pagamento_aguardando": { dot: "aguardando", label: "Aguardando Pagamento", css: "status-aguardando" },
    "pagamento_aprovado": { dot: "aprovado", label: "Pagamento Aprovado", css: "status-aprovado" },
    "enviado": { dot: "enviado", label: "Enviado", css: "status-enviado" },
    "excluido": { dot: "error", label: "Pedido Cancelado/Recusado", css: "status-error" }
};

const $ = (id) => document.getElementById(id);

function navegarPara(telaId) {
    ["tela-catalogo", "tela-adicionar-pedido", "tela-consultar-pedidos"].forEach(id => {
        const el = $(id);
        if (el) el.classList.toggle("hidden", id !== telaId);
    });
    window.scrollTo({ top: 0, behavior: "smooth" });

    if (telaId === "tela-catalogo") {
        carregarProdutos();
    }
}

function conectarSubscriptionPedido(pedidoId) {
    if (conexoesSubscription[pedidoId]) return;

    const socket = executarSubscription(`
        subscription AcompanharPedido($pedidoId: Int!) {
            notificacoesPedido(pedidoId: $pedidoId) {
                pedidoId
                status
                mensagem
                checkoutUrl
            }
        }
    `, {
        pedidoId: pedidoId
    }, (dados) => {

        const data = dados.notificacoesPedido;

        if (!data || data.pedidoId !== pedidoId) return;

        console.log(
            `Pedido #${pedidoId}:`,
            data.status,
            data.mensagem
        );

        const pedido = pedidosFinalizados.find(
            p => p.id === pedidoId
        );

        if (pedido && data.status) {
            pedido.status = data.status;
            pedido.checkout_url = data.checkoutUrl;

            salvarHistoricoLocalStorage();
            atualizarStatusProcesso();

            if ([
                "estoque_ok",
                "pagamento_aguardando",
                "enviado",
                "excluido"
            ].includes(data.status)) {
                carregarProdutos();
            }

            if (!$("tela-consultar-pedidos")
                .classList.contains("hidden")) {
                renderizarHistoricoPedidos();
            }
        }

    }, () => {
        delete conexoesSubscription[pedidoId];

        console.log(
            `Subscription do pedido #${pedidoId} encerrada.`
        );
    });

    conexoesSubscription[pedidoId] = socket;
}

async function carregarProdutos() {
    try {
        const dados = await executarGraphQL(`
            query {
                produtos {
                    produtoId
                    nome
                    valor
                    quantidade
                }
            }
        `);

        produtosCatalogo = dados.produtos.map(p => ({
            produto_id: p.produtoId,
            nome: p.nome,
            valor: p.valor,
            quantidade: p.quantidade
        }));

        renderizarCatalogo();

    } catch (error) {
        console.error(
            "Erro ao consultar produtos:", error
        );

        produtosCatalogo = [];

        $("grid-produtos").innerHTML = `
            <div class="empty-state">
                <p>Não foi possível consultar os produtos.</p>
                <p>Tente novamente mais tarde.</p>
            </div>
        `;
    }
}

function renderizarCatalogo() {
    const grid = $("grid-produtos");
    if (!produtosCatalogo.length) {
        grid.innerHTML = `<div class="empty-state"><p>Nenhum produto disponível.</p></div>`;
        return;
    }

    grid.innerHTML = produtosCatalogo.map(p => {
        const esgotado = p.quantidade <= 0;
        return `
            <div class="product-card ${esgotado ? 'esgotado' : ''}" 
                 onclick="${esgotado ? '' : `abrirTelaAdicionar(${p.produto_id})`}">
                <div class="product-card-top">
                    <h3 class="product-name">${p.nome}</h3>
                    <span class="product-stock">${esgotado ? 'Sem estoque' : `Estoque: ${p.quantidade} un`}</span>
                </div>
                <div class="product-card-bottom">
                    <span class="product-price">R$ ${p.valor.toFixed(2)}</span>
                    <button type="button" class="btn-card-select" ${esgotado ? 'disabled' : ''}>
                        ${esgotado ? 'Esgotado' : 'Selecionar'}
                    </button>
                </div>
            </div>`;
    }).join("");
}

function abrirTelaAdicionar(produtoId) {
    const p = produtosCatalogo.find(item => item.produto_id === produtoId);
    if (!p || p.quantidade <= 0) return;

    produtoSelecionado = p;
    quantidadeSelecionada = 1;

    $("detalhe-produto-nome").textContent = p.nome;
    $("detalhe-produto-preco").textContent = `R$ ${p.valor.toFixed(2)}`;
    $("detalhe-produto-estoque").textContent = `Estoque disponível: ${p.quantidade} unidades`;

    atualizarCalculoQuantidade();
    navegarPara("tela-adicionar-pedido");
}

function atualizarCalculoQuantidade() {
    if (!produtoSelecionado) return;
    $("input-qtd-selecionada").value = quantidadeSelecionada;
    $("detalhe-subtotal-item").textContent = `R$ ${(produtoSelecionado.valor * quantidadeSelecionada).toFixed(2)}`;
    $("btn-diminuir-qtd").disabled = quantidadeSelecionada <= 1;
    $("btn-aumentar-qtd").disabled = quantidadeSelecionada >= produtoSelecionado.quantidade;
}

function adicionarItemAoPedido(p, qtd) {
    const item = pedidoAtual.find(i => i.produto_id === p.produto_id);
    if (item) {
        item.quantidade = Math.min(item.quantidade + qtd, p.quantidade);
    } else {
        pedidoAtual.push({ produto_id: p.produto_id, nome: p.nome, valor: p.valor, quantidade: qtd });
    }
    atualizarUIPedidoAtual();
}

function removerItemDoPedido(produtoId) {
    pedidoAtual = pedidoAtual.filter(i => i.produto_id !== produtoId);
    atualizarUIPedidoAtual();
}

function atualizarUIPedidoAtual() {
    const totalItens = pedidoAtual.reduce((a, b) => a + b.quantidade, 0);
    const totalValor = pedidoAtual.reduce((a, b) => a + (b.valor * b.quantidade), 0);

    $("indicador-pedido-topo")?.classList.toggle("hidden", totalItens === 0);
    if (totalItens > 0) {
        $("indicador-qtd").textContent = `${totalItens} ${totalItens === 1 ? 'item' : 'itens'}`;
        $("indicador-total").textContent = `R$ ${totalValor.toFixed(2)}`;
    }

    $("painel-pedido-andamento")?.classList.toggle("hidden", pedidoAtual.length === 0);
    if (pedidoAtual.length > 0) {
        $("badge-total-itens-andamento").textContent = `${totalItens} itens`;
        $("total-pedido-andamento").textContent = `R$ ${totalValor.toFixed(2)}`;
        $("lista-itens-andamento").innerHTML = pedidoAtual.map(i => `
            <li class="item-andamento-row">
                <div class="item-info">
                    <span class="item-qtd-badge">${i.quantidade}x</span>
                    <span class="item-nome">${i.nome}</span>
                </div>
                <div class="item-acoes">
                    <span class="item-subtotal">R$ ${(i.valor * i.quantidade).toFixed(2)}</span>
                    <button type="button" class="btn-remover-item" onclick="removerItemDoPedido(${i.produto_id})">✕</button>
                </div>
            </li>`).join("");
    }
    atualizarStatusProcesso();
}

async function finalizarPedido() {
    if (!pedidoAtual.length) return;

    const produtos = pedidoAtual.map(i => ({
        produtoId: i.produto_id,
        quantidade: i.quantidade
    }));

    try {
        const dados = await executarGraphQL(`
            mutation CriarPedido(
                $produtos: [ProdutoPedidoInput!]!
            ) {
                criarPedido(produtos: $produtos) {
                    status
                    pedidoId
                    mensagem
                }
            }
        `, {
            produtos: produtos
        });

        const result = dados.criarPedido;

        const novoPedido = {
            id: result.pedidoId,
            data: new Date().toLocaleString("pt-BR"),
            itens: [...pedidoAtual],
            total: pedidoAtual.reduce(
                (a, b) => a + (b.valor * b.quantidade), 0
            ),
            status: "criado"
        };

        pedidosFinalizados.unshift(novoPedido);
        salvarHistoricoLocalStorage();

        conectarSubscriptionPedido(novoPedido.id);
        carregarProdutos();

        pedidoAtual = [];
        produtoSelecionado = null;

        atualizarUIPedidoAtual();
        atualizarBotaoConsultarPedidos();
        navegarPara("tela-consultar-pedidos");
        renderizarHistoricoPedidos();

    } catch (error) {
        alert(`Erro: ${error.message}`);
    }
}

function atualizarStatusProcesso() {
    const totalItens = pedidoAtual.reduce((a, b) => a + b.quantidade, 0);

    if (totalItens > 0) {
        definirDotStatus("montagem", `${totalItens} item(ns) em montagem`);
        return;
    }

    if (pedidosFinalizados.length > 0) {
        const ultimo = pedidosFinalizados[0];
        const config = STATUS_MAP[ultimo.status] || { dot: "aguardando", label: ultimo.status };
        definirDotStatus(config.dot, `${config.label}`);
        return;
    }

    definirDotStatus("empty", "Não há pedidos");
}

function definirDotStatus(tipo, texto) {
    if ($("dot-indicador")) $("dot-indicador").className = `dot dot-${tipo}`;
    if ($("status-texto")) $("status-texto").textContent = texto;
}

function atualizarBotaoConsultarPedidos() {
    const count = pedidosFinalizados.length;
    $("btn-nav-pedidos").disabled = count === 0;
    $("badge-pedidos-count").textContent = count;
    $("badge-pedidos-count").classList.toggle("hidden", count === 0);
    atualizarStatusProcesso();
}

function renderizarHistoricoPedidos() {
    const container = $("container-pedidos-historico");
    if (!pedidosFinalizados.length) {
        container.innerHTML = `<div class="empty-state"><p>Nenhum pedido realizado ainda.</p></div>`;
        return;
    }

    container.innerHTML = pedidosFinalizados.map(p => {
        const config = STATUS_MAP[p.status] || { label: p.status, css: "status-aguardando" };
        const itensHtml = p.itens.map(i => `
            <tr>
                <td>${i.nome}</td>
                <td>${i.quantidade}x</td>
                <td>R$ ${i.valor.toFixed(2)}</td>
                <td class="col-valor">R$ ${(i.quantidade * i.valor).toFixed(2)}</td>
            </tr>`).join("");

        const botaoCheckout = (p.status === "pagamento_aguardando" && p.checkout_url)
            ? `<a href="${p.checkout_url}" target="_blank" class="btn btn-primary btn-pagar-agora">Pagar Agora</a>`
            : "";

        const podeCancelar = ["criado", "estoque_ok", "pagamento_aguardando"].includes(p.status);
        const botaoCancelar = podeCancelar
            ? `<button type="button" class="btn btn-card-cancelar" onclick="cancelarPedido(${p.id})">Cancelar Pedido</button>`
            : "";

        return `
            <div class="pedido-card">
                <div class="pedido-card-top">
                    <div class="pedido-identificador">
                        <span class="pedido-id-tag">Pedido #${p.id}</span>
                        <span class="pedido-data">${p.data}</span>
                    </div>
                    <span class="status-badge ${config.css}">${config.label}</span>
                </div>
                <table class="pedido-itens-tabela">
                    <thead>
                        <tr><th>Produto</th><th>Qtd</th><th>Valor Unit.</th><th class="col-valor">Subtotal</th></tr>
                    </thead>
                    <tbody>${itensHtml}</tbody>
                </table>
                <div class="pedido-card-footer">
                    <div class="pedido-total-box">
                        <span class="pedido-total-label">Total do Pedido:</span>
                        <strong class="pedido-total-valor">R$ ${p.total.toFixed(2)}</strong>
                    </div>
                    <div class="pedido-acoes-footer">
                        ${botaoCheckout}
                        ${botaoCancelar}
                    </div>
                </div>
            </div>`;
    }).join("");
}

async function cancelarPedido(pedidoId) {
    if (!confirm(
        `Deseja realmente cancelar o Pedido #${pedidoId}?`
    )) {
        return;
    }

    try {
        const dados = await executarGraphQL(`
            mutation ExcluirPedido($pedidoId: Int!) {
                excluirPedido(pedidoId: $pedidoId) {
                    status
                    pedidoId
                    mensagem
                }
            }
        `, {
            pedidoId: pedidoId
        });

        const data = dados.excluirPedido;

        const pedido = pedidosFinalizados.find(
            p => p.id === pedidoId
        );

        if (pedido) {
            pedido.status = "excluido";

            salvarHistoricoLocalStorage();
            atualizarStatusProcesso();
            renderizarHistoricoPedidos();
        }

        carregarProdutos();

        alert(
            data.mensagem || "Pedido cancelado com sucesso!"
        );

    } catch (err) {
        alert(`Erro ao cancelar pedido: ${err.message}`);
    }
}

function salvarHistoricoLocalStorage() {
    localStorage.setItem("monster_pedidos_finalizados", JSON.stringify(pedidosFinalizados));
}

function carregarHistoricoLocalStorage() {
    try {
        const salvos = localStorage.getItem(
            "monster_pedidos_finalizados"
        );

        if (salvos) {
            pedidosFinalizados = JSON.parse(salvos);

            atualizarBotaoConsultarPedidos();

            // Reconecta as Subscriptions dos pedidos
            // que ainda estão em processamento.
            pedidosFinalizados.forEach(p => {
                if (!["enviado", "excluido"].includes(p.status)) {
                    conectarSubscriptionPedido(p.id);
                }
            });
        }

    } catch (e) {
        console.warn("Erro ao ler localStorage:", e);
    }
}

document.addEventListener("DOMContentLoaded", () => {
    carregarHistoricoLocalStorage();
    carregarInscricaoPromocaoLocalStorage();
    carregarProdutos();
    atualizarStatusProcesso();
    navegarPara("tela-catalogo");

    // Eventos de Quantidade
    $("btn-diminuir-qtd")?.addEventListener("click", () => {
        if (quantidadeSelecionada > 1) { quantidadeSelecionada--; atualizarCalculoQuantidade(); }
    });

    $("btn-aumentar-qtd")?.addEventListener("click", () => {
        if (produtoSelecionado && quantidadeSelecionada < produtoSelecionado.quantidade) {
            quantidadeSelecionada++; atualizarCalculoQuantidade();
        }
    });

    // Eventos de Botões
    $("btn-acao-adicionar")?.addEventListener("click", () => {
        if (produtoSelecionado) { adicionarItemAoPedido(produtoSelecionado, quantidadeSelecionada); navegarPara("tela-catalogo"); }
    });

    $("btn-acao-finalizar")?.addEventListener("click", () => {
        if (produtoSelecionado) { adicionarItemAoPedido(produtoSelecionado, quantidadeSelecionada); finalizarPedido(); }
    });

    $("btn-finalizar-pedido-resumo")?.addEventListener("click", finalizarPedido);

    $("btn-limpar-pedido")?.addEventListener("click", () => {
        if (confirm("Limpar os itens do pedido atual?")) { pedidoAtual = []; atualizarUIPedidoAtual(); }
    });

    $("btn-nav-pedidos")?.addEventListener("click", () => { renderizarHistoricoPedidos(); navegarPara("tela-consultar-pedidos"); });
    $("btn-voltar-catalogo-1")?.addEventListener("click", () => navegarPara("tela-catalogo"));
    $("btn-voltar-catalogo-2")?.addEventListener("click", () => navegarPara("tela-catalogo"));
    $("logo-header")?.addEventListener("click", () => navegarPara("tela-catalogo"));
});

async function inscreverPromocao() {
    const emailInput = $("input-promocao-email");
    const email = emailInput?.value.trim().toLowerCase();

    const checkboxes = document.querySelectorAll(
        "input[name='categoria']:checked"
    );

    const categorias = Array.from(checkboxes).map(
        cb => cb.value
    );

    if (!email) {
        exibirFeedbackPromocao(
            "Por favor, informe seu e-mail.",
            "erro"
        );
        return;
    }

    if (categorias.length === 0) {
        exibirFeedbackPromocao(
            "Selecione pelo menos uma categoria de promoção.",
            "erro"
        );
        return;
    }

    const btn = $("btn-inscrever-promocao");
    const textoOriginal = btn.innerHTML;

    btn.disabled = true;
    btn.textContent = "Inscrevendo...";

    try {
        const dados = await executarGraphQL(`
            mutation InscreverPromocao(
                $email: String!,
                $categorias: [String!]!
            ) {
                inscreverPromocao(
                    email: $email,
                    categorias: $categorias
                ) {
                    status
                    mensagem
                }
            }
        `, {
            email: email,
            categorias: categorias
        });

        const data = dados.inscreverPromocao;

        localStorage.setItem(CHAVE_EMAIL_PROMOCAO, email);

        conectarSubscriptionPromocao(email);

        exibirFeedbackPromocao(
            data.mensagem || "Inscrição realizada com sucesso!",
            "sucesso"
        );

    } catch (err) {
        exibirFeedbackPromocao(
            `Erro: ${err.message}`,
            "erro"
        );

    } finally {
        btn.disabled = false;
        btn.innerHTML = textoOriginal;
    }
}

async function cancelarPromocao() {
    const emailInput = $("input-promocao-email");
    const email = emailInput?.value.trim().toLowerCase();

    if (!email) {
        exibirFeedbackPromocao(
            "Digite seu e-mail no campo acima para cancelar a inscrição.",
            "erro"
        );

        emailInput?.focus();
        return;
    }

    const btn = $("btn-cancelar-promocao");
    const textoOriginal = btn.innerHTML;

    btn.disabled = true;
    btn.textContent = "Cancelando...";

    try {
        const dados = await executarGraphQL(`
            mutation CancelarPromocao($email: String!) {
                cancelarPromocao(email: $email) {
                    status
                    mensagem
                }
            }
        `, {
            email: email
        });

        const data = dados.cancelarPromocao;

        if (emailSubscriptionPromocao === email) {
            desconectarSubscriptionPromocao();

            $("painel-notificacoes-promocao").classList.add("hidden");

            $("lista-notificacoes-promocao").replaceChildren();
        }

        if (localStorage.getItem(CHAVE_EMAIL_PROMOCAO) === email) {
            localStorage.removeItem(CHAVE_EMAIL_PROMOCAO);
        }

        exibirFeedbackPromocao(
            data.mensagem || "Inscrição cancelada com sucesso.",
            "sucesso"
        );

    } catch (err) {
        exibirFeedbackPromocao(
            `Erro: ${err.message}`,
            "erro"
        );

    } finally {
        btn.disabled = false;
        btn.innerHTML = textoOriginal;
    }
}

function exibirFeedbackPromocao(mensagem, tipo) {
    const el = $("promocao-feedback");
    if (!el) return;
    el.textContent = mensagem;
    el.className = `promocao-feedback feedback-${tipo}`;
    el.classList.remove("hidden");
}

function exibirNotificacaoPromocao(promocao) {
    const lista = $("lista-notificacoes-promocao");

    if (!lista) return;

    const formatarMoeda = valor =>
        Number(valor).toLocaleString("pt-BR", {
            style: "currency",
            currency: "BRL"
        });

    const card = document.createElement("article");
    card.className = "notificacao-promocao";

    const categoria = document.createElement("span");
    categoria.className = "notificacao-promocao-categoria";
    categoria.textContent = promocao.categoria;

    const nome = document.createElement("h4");
    nome.className = "notificacao-promocao-nome";
    nome.textContent = promocao.nome;

    const precos = document.createElement("div");
    precos.className = "notificacao-promocao-precos";

    const precoOriginal = document.createElement("span");
    precoOriginal.className = "notificacao-preco-original";
    precoOriginal.textContent = formatarMoeda(
        promocao.valorOriginal
    );

    const precoPromocional = document.createElement("strong");
    precoPromocional.className = "notificacao-preco-promocional";
    precoPromocional.textContent = formatarMoeda(
        promocao.valorPromocional
    );

    const desconto = document.createElement("span");
    desconto.className = "notificacao-promocao-desconto";
    desconto.textContent = `${promocao.descontoPercentual}% OFF`;

    const horario = document.createElement("p");
    horario.className = "notificacao-promocao-horario";
    horario.textContent = `Recebida às ${
        new Date().toLocaleTimeString("pt-BR")
    }`;

    precos.append(
        precoOriginal,
        precoPromocional,
        desconto
    );

    card.append(
        categoria,
        nome,
        precos,
        horario
    );

    lista.prepend(card);

    while (lista.children.length > 20) {
        lista.lastElementChild.remove();
    }
}

function desconectarSubscriptionPromocao() {
    const socket = conexaoSubscriptionPromocao;

    conexaoSubscriptionPromocao = null;
    emailSubscriptionPromocao = null;

    if (socket) {
        socket.close();
    }
}

function conectarSubscriptionPromocao(email) {
    email = email.trim().toLowerCase();

    if (!email) return;

    if (
        emailSubscriptionPromocao === email &&
        conexaoSubscriptionPromocao &&
        [
            WebSocket.CONNECTING,
            WebSocket.OPEN
        ].includes(conexaoSubscriptionPromocao.readyState)
    ) {
        return;
    }

    desconectarSubscriptionPromocao();

    emailSubscriptionPromocao = email;

    const painel = $("painel-notificacoes-promocao");
    const status = $("status-subscription-promocao");
    const lista = $("lista-notificacoes-promocao");

    painel.classList.remove("hidden");
    lista.replaceChildren();

    status.textContent = `Aguardando promoções para ${email}...`;

    const socket = executarSubscription(`
        subscription ReceberPromocoes($email: String!) {
            notificacoesPromocao(email: $email) {
                produtoId
                nome
                categoria
                valorOriginal
                valorPromocional
                descontoPercentual
                timestamp
            }
        }
    `, {
        email: email
    }, (dados) => {

        if (conexaoSubscriptionPromocao !== socket) return;

        const promocao = dados.notificacoesPromocao;

        if (!promocao) return;

        console.log("Promoção recebida:", promocao);

        status.textContent = `Recebendo promoções para ${email}`;

        exibirNotificacaoPromocao(promocao);

    }, () => {

        if (conexaoSubscriptionPromocao !== socket) return;

        conexaoSubscriptionPromocao = null;
        emailSubscriptionPromocao = null;

        status.textContent =
            "Conexão encerrada. Recarregue a página para reconectar.";

        console.log("Subscription de promoções encerrada.");
    });

    conexaoSubscriptionPromocao = socket;
}

function carregarInscricaoPromocaoLocalStorage() {
    const email = localStorage.getItem(
        CHAVE_EMAIL_PROMOCAO
    );

    if (!email) return;

    $("input-promocao-email").value = email;

    conectarSubscriptionPromocao(email);
}