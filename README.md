# CoH3 BR Scheduler

Agendador automático (GitHub Actions) que verifica a cada 5 minutos as partidas recentes dos jogadores brasileiros de Company of Heroes 3 na API pública da Relic e dispara os workflows dos repositórios privados `coh3-br-tracker` e `coh3-br-ranking` somente quando necessário.

Secrets: `TRACKER_DISPATCH_TOKEN` (obrigatório) e `RANKING_DISPATCH_TOKEN` (opcional).
Para pausar, defina a variável `SCHEDULER_AUTO_RELAY_ENABLED=false`.
