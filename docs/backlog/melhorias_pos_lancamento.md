# Brasileirão BI — melhorias pós-lançamento

**Status:** backlog técnico, fora do escopo da entrega multitemporada atual.  
**Registrado em:** 2026-12-14.  
**Regra de escopo:** não implementar os itens abaixo antes da conclusão, homologação e publicação controlada da versão em desenvolvimento.

## Contexto

O Brasileirão BI está migrando para execução multitemporada com `CURRENT_SEASON` configurável, histórico de clubes e partidas e prior dinâmico para promovidos. A complexidade de integração aumenta a importância de diagnósticos reproduzíveis e do controle de execução por temporada.

Uma previsão esportiva é **condicional às informações conhecidas no momento da previsão**. Mudanças de forma, elenco, comissão técnica, calendário e circunstâncias competitivas podem alterar a trajetória real. Diferença entre a previsão e o resultado futuro **não prova isoladamente defeito na implementação**; avaliar separadamente consistência, calibração, erro retrospectivo e capacidade preditiva. Não prometer precisão absoluta.

## BL-01 — Simulação dinâmica de placares e critérios de desempate no Monte Carlo

**Limitação atual confirmada no código:** em `src/brasileirao_bi/etl/monte_carlo.py`, `run_simulations()` sorteia o desfecho por partida e atualiza **pontos e vitórias**. Os vetores `goal_diff` (saldo de gols) e `goals_for` (gols marcados) são copiados do estado inicial e **permanecem congelados** durante cada simulação. A classificação utiliza pontos, vitórias, saldo, gols marcados e ID do clube como último desempate determinístico. Assim, um clube pode acumular vitórias futuras simuladas sem evolução correspondente de saldo/gols, tornando os desempates menos realistas.

**Melhoria proposta para uma versão posterior:**
- Simular placares coerentes por partida, não apenas vitória/empate/derrota; assegurar que o placar gerado corresponda ao resultado sorteado.
- Atualizar gols marcados, gols sofridos e saldo em cada cenário, mantendo a coerência bilateral de cada jogo.
- Aplicar a ordem de desempate do campeonato aos atributos atualizados; tratar casos não resolvidos explicitamente sem sugerir certeza.
- Comparar distribuição de posições e calibração frente à versão atual, usando cortes temporais (pré-temporada, rodada 19, rodada 30), sementes fixas e baselines simples.
- Preservar reprodutibilidade (`seed`, `n_sims`, versão do modelo) e avaliar custo computacional.

**Critérios de aceite sugeridos:** resultados e gols compatíveis em todas as partidas simuladas; 20 clubes e 20 posições por simulação; conservação de pontos por resultado; distribuições somando 100% por clube; nenhum vazamento de resultados posteriores à data de corte; regressões comparativas e documentação das novas premissas.

## BL-02 — Detecção e configuração dinâmica da temporada operacional

**Situação atual:** `src/brasileirao_bi/config/seasons.py` obtém `CURRENT_SEASON` de `BRASILEIRAO_CURRENT_SEASON`, com padrão 2026. Esse mecanismo é deliberadamente explícito durante a migração atual.

**Melhoria futura:** derivar a temporada operacional combinando calendário e informações da API football-data.org/BSA; validar estado do campeonato e disponibilidade de calendário; manter **override explícito e auditável** para homologação, QA, backtesting e recuperação operacional. Evitar inferir automaticamente a temporada de dados incompletos e impedir reconstrução acidental de temporadas encerradas.

**Critérios de aceite sugeridos:** consistência entre fontes; documentação da precedência override/API/calendário; recusa explícita de anos/estados inconsistentes; testes nas transições entre temporadas; proteção de HML e PRD; idempotência.

## BL-03 — Observabilidade, mensagens de erro e rastreabilidade operacional

**Motivação:** pipeline multitemporada com camadas de extração, ingestão, Curated, Transform, Monte Carlo e Views demanda identificação rápida da etapa que falhou e de seus efeitos.

**Melhoria futura:**
- Logs estruturados com `run_id`, `timestamp_utc`, `environment`, `project`, `dataset`, `season`, `stage`, `step`, `status`, duração e detalhes relevantes de exceções.
- Categorias de erro acionáveis: configuração, acesso/permissão, origem/API, calendário, identidade de clubes, qualidade/cardinalidade, esquema SQL, cota/custo e execução.
- Mensagens distinguindo falha de validação prevista (`[BLOQUEADO]`, sem escrita) de erro inesperado; registrar contexto e causa de maneira rastreável.
- Registro persistente em destino apropriado, com retenção, custos e políticas de acesso; sem registrar segredos, tokens ou payloads sensíveis.
- Alertas para falhas relevantes e sumário por execução; vincular o log ao job do BigQuery quando existir.
- Sem mascarar exceções nem declarar sucesso quando uma etapa falhar; resultado final de execução com código de saída correto.

**Critérios de aceite sugeridos:** uma falha simulada por camada permite identificar rapidamente o passo, a temporada, o ambiente, a causa e se houve escrita parcial; registros são pesquisáveis e correlacionáveis pelo `run_id`; alertas não disparam incorretamente para bloqueios deliberados.

## Evidência de QA da entrega atual (não implica implantação em 2027)

- QA de 2026, corte após rodada 19: 380 partidas no snapshot, sendo 190 finalizadas e 190 futuras, 20 clubes com 19 jogos disputados e 19 restantes por clube.
- Monte Carlo: 2.000 simulações, `seed=42`, distribuições consistentes para 20 clubes e 20 posições.
- Comparação retrospectiva de pontos finais: Monte Carlo MAE 7,034 / RMSE 8,617; determinístico com prior MAE 8,219 / RMSE 9,435; ritmo do primeiro turno MAE 6,400 / RMSE 8,081. Essas métricas medem erro nesse corte, não uma garantia de previsões futuras.
- Views reais de saída testadas com dados QA de rodada 19: `vw_monte_carlo_summary` retornou 20 clubes; `vw_monte_carlo_neighbors` retornou 94 pares, 20 âncoras e raio de ±2 posições.
- QA executado com SELECT/dry-run na HML, sem criar ou alterar tabelas/views operacionais.
- Sem calendário de 2027 em `raw_matches` na data do diagnóstico; execução operacional 2027 permanece bloqueada por prechecks.

## Política de entrega

1. Finalizar agora a integração e os testes multitemporada planejados, sem incluir BL-01/02/03.
2. Registrar no Git este backlog para servir de referência na próxima versão.
3. Após a publicação controlada, reavaliar em conjunto ordem, impacto, esforço e critérios de aceite dos três itens.
