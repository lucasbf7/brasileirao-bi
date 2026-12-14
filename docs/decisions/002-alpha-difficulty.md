# Decisão 002 — `alpha_difficulty` na versão multitemporada

**Estado:** decisão para a versão corrente (2026/2027).  
**Ambiente de validação:** BigQuery HML (`brasileirao_bi_hml`).  
**Referência:** backtest de 2026, corte após a rodada 19, prior histórico dinâmico aplicado.

## Questão

Definir o padrão operacional do ajuste de dificuldade aplicado ao PPJ previsto de cada partida, sem ampliar o escopo da publicação ou ajustar parâmetros apenas para otimizar um corte retrospectivo.

## Evidência observada

Foram comparadas as projeções a partir do mesmo snapshot de 2026 (20 clubes, 190 partidas futuras, 380 observações no nível clube-partida), variando apenas `alpha_difficulty`.

| alpha_difficulty | MAE | RMSE | Viés médio |
|---:|---:|---:|---:|
| 0,00 | 8,219 | **9,435** | **+0,003** |
| 0,35 | **8,169** | 9,540 | +0,126 |

`alpha=0,35` reduziu o MAE em 0,050 ponto (aproximadamente 0,61%), mas elevou o RMSE em 0,105 ponto (aproximadamente 1,11%). O viés médio também ficou ligeiramente mais positivo. As diferenças são pequenas e um único checkpoint não permite estabelecer superioridade geral.

## Decisão

**Manter `alpha_difficulty=0.35` como padrão já existente no pipeline**, sem modificar a fórmula nem procurar um novo ótimo nesta publicação. O valor permanece configurável pela opção `--alpha-difficulty` para análises e QA.

A decisão prioriza a estabilidade da implementação e a função pretendida do ajuste de dificuldade; não afirma que `0,35` é estatisticamente superior a `0`.

## Alcance efetivo no código atual

1. `transforms/projection.py` calcula `expected_points_adj` e `expected_points_bucket_adj` a partir do ajuste. A versão não ajustada (`expected_points`, `expected_points_bucket`) continua disponível.
2. `fact_projection_micro` preserva as duas variantes, inclusive `projected_points_total` e `projected_points_total_adj`.
3. **A view sazonal `vw_league_projection_{season}` atualmente seleciona `projected_points_total` (sem ajuste) como `pontos_projetados`.** Assim, seu indicador principal não muda com `alpha_difficulty`.
4. **A view `vw_monte_carlo_matches_{season}` consome o resultado coerente produzido a partir do bucket não ajustado.** O Monte Carlo corrente não usa diretamente `expected_points_bucket_adj`; mudar `alpha` não altera esse bucket utilizado na simulação.

Portanto, a comparação acima avalia a **projeção contínua ajustada**, e não mede diretamente o efeito sobre a view principal da liga ou o Monte Carlo.

## Validação e limites

- Prior corrigido: 380 linhas QA sem divergências entre `ppj_final_previsao` e `resultado_esperado_matchup`.
- Views de entrada: 12 dry-runs de 2026 aprovados; 2027 validado estruturalmente, sem calendário.
- Monte Carlo: 2.000 simulações com o estado real da rodada 19, sem vazamento da classificação final; ambas as views de saída validadas com SELECT em HML.
- Não converter a diferença entre previsão e resultado posterior em diagnóstico automático de erro do modelo. A previsão é condicional às informações daquele momento.
- Alterar qual variante (`base` ou `ajustada`) alimenta o painel principal ou o Monte Carlo seria outra mudança funcional e exigiria testes específicos; **não será feito nesta versão**.

**Regra operacional:** 2027 continua bloqueada para execução completa até calendário, identidades e dependências estarem homologados. A PRD permanece intocada.
