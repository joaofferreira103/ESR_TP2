# Logs dos testes no CORE

Cada pasta é uma cópia da pasta `logs/` no fim de um teste (`cp -r logs logs_testes/<teste>`), com o `.log` e o `.out` de cada nó e do bootstrapper.

| Pasta | Teste | Onde está descrito |
|---|---|---|
| `T1` a `T7a10` | Fase 2: overlay, métricas e falhas (T1 a T10) | `docs/resultados_testes_core.md`, `docs/erros_testes.md` |
| `R2` a `R10` | Retestes depois das correções dos erros 1 a 8 | `docs/erros_testes.md` |
| `R` | Corrida sem registo nos documentos | |
| `dados` | Fase 4: plano de dados | |
| `streaming` | Fase 5: streaming (S1 a S12) | `docs/testes_fase5.md` |
| `mbb` | Fase 6: make-before-break (M1) | `docs/testes_fase6.md` |
| `failover`, `freeze` | Fase 6: crash (S7) e freeze (F1) da Origem | `docs/testes_fase6.md` |
| `bw_full`, `bw_latency` | Fase 6: link de 1 Mbps, custo completo (B1a) e só latência (B1b) | `docs/testes_fase6.md` |
| `buffer`, `buffer_2` | Freeze do O4 na topologia com 1 Mbps, antes e depois da correção do erro 9 | `docs/erros_testes.md` (erro 9) |
