defmodule Malachi.I18n do
  @moduledoc """
  Internationalization module for Malachi.
  Supports Brazilian Portuguese (pt_BR) and American English (en_US).

  ## Configuration

      config :malachi, :locale, "pt_BR"  # or "en_US"

  ## Usage

      Malachi.I18n.t(:metrics_started)
      Malachi.I18n.t(:transport_enabled, transport: "TLS", port: 4040)
  """

  @translations %{
    tcp_server_started: %{
      "pt_BR" => "🚀 Malachi TCP Server na porta %{port} com %{acceptors} acceptors",
      "en_US" => "🚀 Malachi TCP Server on port %{port} with %{acceptors} acceptors"
    },
    transport_enabled: %{
      "pt_BR" => "🔒 Transporte %{transport} habilitado na porta %{port}",
      "en_US" => "🔒 %{transport} transport enabled on port %{port}"
    },
    tls_handshake_failed: %{
      "pt_BR" => "Falha no handshake TLS: %{reason}",
      "en_US" => "TLS handshake failed: %{reason}"
    },
    socket_hand_off_failed: %{
      "pt_BR" => "Falha ao entregar o socket aceito ao processo de conexão: %{reason}",
      "en_US" => "Failed to hand the accepted socket to its connection process: %{reason}"
    },
    # TLS Validator translations
    tls_validation_started: %{
      "pt_BR" => "🔒 Iniciando validação TLS...",
      "en_US" => "🔒 Starting TLS validation..."
    },
    tls_validation_success: %{
      "pt_BR" => "✅ Validação TLS concluída com sucesso",
      "en_US" => "✅ TLS validation completed successfully"
    },
    tls_validation_failed: %{
      "pt_BR" => "❌ Falha na validação TLS: %{reason}",
      "en_US" => "❌ TLS validation failed: %{reason}"
    },
    tls_required_but_disabled: %{
      "pt_BR" =>
        "═══════════════════════════════════════════════════════════════\nERRO DE SEGURANÇA: TLS é obrigatório em produção\n═══════════════════════════════════════════════════════════════\n\nConfigure certificados TLS:\n  MALACHI_TLS_CERTFILE=/caminho/para/certificado.pem\n  MALACHI_TLS_KEYFILE=/caminho/para/chave_privada.pem\n  MALACHI_ENABLE_TLS=true\n\nOu desabilite a exigência de TLS (NÃO RECOMENDADO):\n  MALACHI_REQUIRE_TLS=false\n═══════════════════════════════════════════════════════════════",
      "en_US" =>
        "═══════════════════════════════════════════════════════════════\nSECURITY ERROR: TLS is required in production\n═══════════════════════════════════════════════════════════════\n\nConfigure TLS certificates:\n  MALACHI_TLS_CERTFILE=/path/to/certificate.pem\n  MALACHI_TLS_KEYFILE=/path/to/private_key.pem\n  MALACHI_ENABLE_TLS=true\n\nOr disable TLS requirement (NOT RECOMMENDED):\n  MALACHI_REQUIRE_TLS=false\n═══════════════════════════════════════════════════════════════"
    },
    tls_cert_file_not_found: %{
      "pt_BR" => "Arquivo de certificado TLS não encontrado: %{path}",
      "en_US" => "TLS certificate file not found: %{path}"
    },
    tls_cert_file_unreadable: %{
      "pt_BR" => "Arquivo de certificado TLS não pode ser lido: %{path} (%{reason})",
      "en_US" => "TLS certificate file cannot be read: %{path} (%{reason})"
    },
    tls_key_file_not_found: %{
      "pt_BR" => "Arquivo de chave privada TLS não encontrado: %{path}",
      "en_US" => "TLS private key file not found: %{path}"
    },
    tls_key_file_unreadable: %{
      "pt_BR" => "Arquivo de chave privada TLS não pode ser lido: %{path} (%{reason})",
      "en_US" => "TLS private key file cannot be read: %{path} (%{reason})"
    },
    tls_cert_expired: %{
      "pt_BR" => "Certificado TLS EXPIRADO em %{expiry_date}",
      "en_US" => "TLS certificate EXPIRED on %{expiry_date}"
    },
    tls_cert_expiring_soon: %{
      "pt_BR" => "⚠️ Certificado TLS expira em %{days} dias (%{expiry_date})",
      "en_US" => "⚠️ TLS certificate expires in %{days} days (%{expiry_date})"
    },
    tls_cert_valid: %{
      "pt_BR" => "Certificado TLS válido até %{expiry_date} (%{days} dias restantes)",
      "en_US" => "TLS certificate valid until %{expiry_date} (%{days} days remaining)"
    },
    tls_cert_not_yet_valid: %{
      "pt_BR" => "Certificado TLS ainda não é válido (início: %{not_before})",
      "en_US" => "TLS certificate not yet valid (starts: %{not_before})"
    },
    tls_cert_empty: %{
      "pt_BR" => "Arquivo de certificado TLS está vazio: %{path}",
      "en_US" => "TLS certificate file is empty: %{path}"
    },
    tls_cert_wrong_format: %{
      "pt_BR" => "Certificado TLS em formato inválido (esperado PEM): %{path}",
      "en_US" => "TLS certificate in invalid format (expected PEM): %{path}"
    },
    tls_key_cert_mismatch: %{
      "pt_BR" => "Chave privada TLS não corresponde ao certificado",
      "en_US" => "TLS private key does not match certificate"
    },
    tls_weak_key_size: %{
      "pt_BR" => "⚠️ Chave TLS com tamanho fraco: %{size} bits (mínimo recomendado: %{min_size} bits)",
      "en_US" => "⚠️ Weak TLS key size: %{size} bits (minimum recommended: %{min_size} bits)"
    },
    tls_unsupported_version: %{
      "pt_BR" => "Versão TLS insegura configurada: %{version}. Use apenas TLS 1.2 ou 1.3.",
      "en_US" => "Insecure TLS version configured: %{version}. Use TLS 1.2 or 1.3 only."
    },
    tls_key_world_readable: %{
      "pt_BR" => "⚠️ Chave privada TLS tem permissões muito abertas: %{path}",
      "en_US" => "⚠️ TLS private key has overly permissive permissions: %{path}"
    },
    tls_versions_configured: %{
      "pt_BR" => "Versões TLS configuradas: %{versions}",
      "en_US" => "TLS versions configured: %{versions}"
    },
    tls_cert_not_configured: %{
      "pt_BR" => "Arquivo de certificado TLS não configurado (MALACHI_TLS_CERTFILE)",
      "en_US" => "TLS certificate file not configured (MALACHI_TLS_CERTFILE)"
    },
    tls_key_not_configured: %{
      "pt_BR" => "Arquivo de chave privada TLS não configurado (MALACHI_TLS_KEYFILE)",
      "en_US" => "TLS private key file not configured (MALACHI_TLS_KEYFILE)"
    },
    acceptor_started: %{
      "pt_BR" => "Acceptor #%{id} iniciado",
      "en_US" => "Acceptor #%{id} started"
    },
    accept_error: %{
      "pt_BR" => "Erro no accept: %{reason}",
      "en_US" => "Accept error: %{reason}"
    },
    metrics_started: %{
      "pt_BR" => "✅ Sistema de métricas iniciado",
      "en_US" => "✅ Metrics system started"
    },
    console_started: %{
      "pt_BR" => "Console do Malachi servindo em %{scheme}://localhost:%{port}",
      "en_US" => "Malachi console serving at %{scheme}://localhost:%{port}"
    },
    console_bundle_absent: %{
      "pt_BR" =>
        "Console sem bundle: %{dir} não tem index.html. O endpoint sobe e responde 503 até um release " <>
          "trazer o bundle",
      "en_US" =>
        "Console bundle absent: %{dir} holds no index.html. The endpoint starts and answers 503 until a " <>
          "release carries the bundle"
    },
    console_asset_unreadable: %{
      "pt_BR" => "Console deixou de fora %{path}: não foi possível ler (%{reason})",
      "en_US" => "Console left out %{path}: it could not be read (%{reason})"
    },
    console_listen_failed: %{
      "pt_BR" =>
        "O endpoint HTTP não abriu a porta %{port} (%{reason}). Sem ele o nó não tem /health, /ready nem " <>
          "/metrics, então o boot para aqui; libere a porta ou defina MALACHI_DASHBOARD_PORT e reinicie",
      "en_US" =>
        "The HTTP endpoint could not listen on port %{port} (%{reason}). Without it the node has no /health, " <>
          "/ready or /metrics, so the boot stops here; free the port or set MALACHI_DASHBOARD_PORT and restart"
    },
    console_tls_off: %{
      "pt_BR" =>
        "O console serve HTTP puro porque MALACHI_DASHBOARD_TLS=false, embora este nó atenda os clientes por TLS: " <>
          "senhas e sessões passam em texto claro nessa porta. Remova a variável quando sondas, coletores e proxies " <>
          "usarem HTTPS",
      "en_US" =>
        "The console serves plain HTTP because of MALACHI_DASHBOARD_TLS=false, although this node serves its clients " <>
          "over TLS: passwords and sessions cross that port in the clear. Unset it once probes, scrapers and proxies " <>
          "use HTTPS"
    },
    console_plain_http_refused: %{
      "pt_BR" =>
        "Uma requisição HTTP pura de %{address} foi recusada na porta do console, que serve HTTPS. Mude a URL dessa " <>
          "sonda, coletor ou proxy para https://, ou defina MALACHI_DASHBOARD_TLS=false enquanto isso. Este aviso sai " <>
          "no máximo uma vez por minuto",
      "en_US" =>
        "A plain HTTP request from %{address} was refused on the console's port, which serves HTTPS. Change the URL " <>
          "of that probe, scraper or proxy to https://, or set MALACHI_DASHBOARD_TLS=false meanwhile. This warning is " <>
          "logged at most once a minute"
    },
    dashboard_cookie_plain: %{
      "pt_BR" =>
        "Cookie de sessão do console sem Secure. O listener serve HTTP puro; defina " <>
          "MALACHI_DASHBOARD_SECURE_COOKIE=true se um proxy terminar TLS na frente dele",
      "en_US" =>
        "Console session cookie is not marked Secure. This listener serves plain HTTP; set " <>
          "MALACHI_DASHBOARD_SECURE_COOKIE=true when a TLS-terminating proxy sits in front of it"
    },
    dashboard_cookie_secure_https: %{
      "pt_BR" => "Cookie de sessão do console marcado como Secure, e HSTS conforme configurado: esta porta serve HTTPS",
      "en_US" => "Console session cookie is marked Secure, and HSTS is sent as configured: this port serves HTTPS"
    },
    dashboard_cookie_secure: %{
      "pt_BR" =>
        "Cookie de sessão do console marcado como Secure. Isso pressupõe um proxy terminando TLS na " <>
          "frente: alcançado direto por HTTP, o navegador descarta os cookies e todo login é recusado como " <>
          "se a página tivesse expirado",
      "en_US" =>
        "Console session cookie is marked Secure. That assumes a TLS-terminating proxy in front: " <>
          "reached directly over HTTP, the browser drops the cookies and every login is refused as if the " <>
          "page had expired"
    },
    dashboard_cookie_secure_over_plain: %{
      "pt_BR" =>
        "Cookie Secure emitido, mas a requisição chegou com X-Forwarded-Proto: %{proto}. Se o navegador " <>
          "alcança o console por HTTP puro, ele descarta os cookies e todo login é recusado como se a " <>
          "página tivesse expirado",
      "en_US" =>
        "Issued a Secure cookie, but the request arrived with X-Forwarded-Proto: %{proto}. If the browser " <>
          "reaches the console over plain HTTP it drops the cookies and every login is refused as if the " <>
          "page had expired"
    },
    dashboard_cookie_plain_over_https: %{
      "pt_BR" =>
        "Requisição chegou com X-Forwarded-Proto: https, mas o cookie de sessão não está marcado como " <>
          "Secure. Defina MALACHI_DASHBOARD_SECURE_COOKIE=true para o navegador não o enviar por HTTP",
      "en_US" =>
        "Request arrived with X-Forwarded-Proto: https, but the session cookie is not marked Secure. Set " <>
          "MALACHI_DASHBOARD_SECURE_COOKIE=true so the browser will not send it over plain HTTP"
    },
    dashboard_csp_weak_override: %{
      "pt_BR" =>
        "MALACHI_DASHBOARD_CSP permite código inline ou eval (%{csp}). Isso abre o console a script " <>
          "injetado; remova 'unsafe-inline', 'unsafe-eval' e 'unsafe-hashes' ou deixe a variável sem valor " <>
          "para usar a política padrão",
      "en_US" =>
        "MALACHI_DASHBOARD_CSP allows inline code or eval (%{csp}). That opens the console to injected " <>
          "script; drop 'unsafe-inline', 'unsafe-eval' and 'unsafe-hashes', or leave the variable unset for the " <>
          "default policy"
    },
    rate_limiter_started: %{
      "pt_BR" => "✅ RateLimiter iniciado",
      "en_US" => "✅ RateLimiter started"
    },
    rate_limiter_cleanup: %{
      "pt_BR" => "RateLimiter: %{count} buckets expirados limpos",
      "en_US" => "RateLimiter: cleaned %{count} expired buckets"
    },
    connection_limiter_started: %{
      "pt_BR" => "✅ ConnectionLimiter iniciado",
      "en_US" => "✅ ConnectionLimiter started"
    },
    auth_started: %{
      "pt_BR" => "✅ Sistema de autenticação iniciado",
      "en_US" => "✅ Authentication system started"
    },
    auth_success: %{
      "pt_BR" => "🔓 Usuário '%{username}' autenticado",
      "en_US" => "🔓 User '%{username}' authenticated"
    },
    auth_failed: %{
      "pt_BR" => "🔒 Falha na autenticação: '%{username}'",
      "en_US" => "🔒 Authentication failed: '%{username}'"
    },
    auth_user_not_found: %{
      "pt_BR" => "🔒 Usuário não encontrado: '%{username}'",
      "en_US" => "🔒 User not found: '%{username}'"
    },
    user_created: %{
      "pt_BR" => "👤 Usuário criado: '%{username}'",
      "en_US" => "👤 User created: '%{username}'"
    },
    user_removed: %{
      "pt_BR" => "👤 Usuário removido: '%{username}'",
      "en_US" => "👤 User removed: '%{username}'"
    },
    password_changed: %{
      "pt_BR" => "🔑 Senha alterada: '%{username}'",
      "en_US" => "🔑 Password changed: '%{username}'"
    },
    default_users_loaded: %{
      "pt_BR" => "👥 %{count} usuários padrão carregados",
      "en_US" => "👥 %{count} default users loaded"
    },
    user_role_changed: %{
      "pt_BR" => "Papel de console do usuário '%{username}' alterado para %{role}",
      "en_US" => "Console role of user '%{username}' set to %{role}"
    },
    api_token_created: %{
      "pt_BR" => "Token de API somente leitura '%{name}' criado para o usuário '%{username}'",
      "en_US" => "Read-only API token '%{name}' created for user '%{username}'"
    },
    api_token_revoked: %{
      "pt_BR" => "Token de API '%{name}' do usuário '%{username}' revogado",
      "en_US" => "API token '%{name}' of user '%{username}' revoked"
    },
    default_user_role_pending: %{
      "pt_BR" => "Usuário padrão '%{username}' não criado: ele tem papel de console e %{reason}",
      "en_US" => "Default user '%{username}' not created: it carries a console role and %{reason}"
    },
    # Security hardening translations
    account_locked: %{
      "pt_BR" => "🔒 Conta bloqueada: '%{username}' (desbloqueio em %{time_remaining_ms}ms)",
      "en_US" => "🔒 Account locked: '%{username}' (unlock in %{time_remaining_ms}ms)"
    },
    session_hijack_attempt: %{
      "pt_BR" => "⚠️ Tentativa de sequestro de sessão detectada: '%{username}' (IP: %{ip})",
      "en_US" => "⚠️ Session hijack attempt detected: '%{username}' (IP: %{ip})"
    },
    audit_log_started: %{
      "pt_BR" => "✅ Sistema de auditoria iniciado (retenção: %{retention_days} dias)",
      "en_US" => "✅ Audit log system started (retention: %{retention_days} days)"
    },
    policy_defined: %{
      "pt_BR" => "📜 Política de armazenamento %{policy} definida por %{actor}",
      "en_US" => "📜 Storage policy %{policy} defined by %{actor}"
    },
    policy_deleted: %{
      "pt_BR" => "🗑️ Política de armazenamento %{policy} removida por %{actor}",
      "en_US" => "🗑️ Storage policy %{policy} deleted by %{actor}"
    },
    blocked_range_sealed: %{
      "pt_BR" =>
        "🔒 Range %{range} do tópico %{topic} selado por %{actor} no offset %{offset}; %{lost} offsets declarados perdidos",
      "en_US" =>
        "🔒 Range %{range} of topic %{topic} sealed by %{actor} at offset %{offset}; %{lost} offsets declared lost"
    },
    topic_policy_bound: %{
      "pt_BR" => "🔗 Tópico %{topic} vinculado à política %{policy} por %{actor}",
      "en_US" => "🔗 Topic %{topic} bound to policy %{policy} by %{actor}"
    },
    topic_policy_unbound: %{
      "pt_BR" => "🔗 Tópico %{topic} desvinculado da sua política por %{actor}",
      "en_US" => "🔗 Topic %{topic} detached from its policy by %{actor}"
    },
    topic_purged: %{
      "pt_BR" =>
        "✂️ Tópico %{topic} purgado até %{point} por %{actor}: início lógico movido em %{ranges} range(s) " <>
          "(purge lógico: os registros continuam em disco até a retenção remover o segmento inteiro)",
      "en_US" =>
        "✂️ Topic %{topic} purged up to %{point} by %{actor}: logical start moved on %{ranges} range(s) " <>
          "(logical purge: the records stay on disk until retention removes their whole segment)"
    },
    topic_purged_for_request: %{
      "pt_BR" =>
        "✂️ Tópico %{topic} purgado até %{point} por %{actor} para o pedido %{request}: início lógico movido em " <>
          "%{ranges} range(s) (purge lógico: os registros continuam em disco até a retenção remover o segmento inteiro)",
      "en_US" =>
        "✂️ Topic %{topic} purged up to %{point} by %{actor} for request %{request}: logical start moved on " <>
          "%{ranges} range(s) (logical purge: the records stay on disk until retention removes their whole segment)"
    },
    purge_request_not_recorded: %{
      "pt_BR" =>
        "⛔ O pedido %{request} de %{actor} para o tópico %{topic} não pôde ser gravado no log de auditoria; " <>
          "o purge foi recusado",
      "en_US" =>
        "⛔ Request %{request} by %{actor} for topic %{topic} could not be written to the audit log; " <>
          "the purge was refused"
    },
    purge_plan_callback_failed: %{
      "pt_BR" => "⚠️ O registro do plano de purge do tópico %{topic} falhou: %{reason}; o purge segue",
      "en_US" => "⚠️ Recording the purge plan of topic %{topic} failed: %{reason}; the purge goes on"
    },
    purge_audit_flush_failed: %{
      "pt_BR" =>
        "⚠️ Não foi possível descarregar o log de auditoria de um purge: %{reason}; a entrada será escrita quando ele se recuperar",
      "en_US" => "⚠️ Could not flush the audit log for a purge: %{reason}; the entry is written when it recovers"
    },
    purge_request_recorded: %{
      "pt_BR" => "📋 Pedido de purge %{request} registrado por %{actor} para o tópico %{topic} até %{point}",
      "en_US" => "📋 Purge request %{request} recorded by %{actor} for topic %{topic} up to %{point}"
    },
    legal_hold_set: %{
      "pt_BR" => "🔒 Legal hold colocado no tópico %{topic} por %{actor}: %{reason}",
      "en_US" => "🔒 Legal hold placed on topic %{topic} by %{actor}: %{reason}"
    },
    legal_hold_released: %{
      "pt_BR" => "🔓 Legal hold liberado no tópico %{topic} por %{actor}; a próxima varredura aplica a retenção de novo",
      "en_US" => "🔓 Legal hold released on topic %{topic} by %{actor}; the next sweep applies retention again"
    },
    topic_deleted: %{
      "pt_BR" => "🗑️ Tópico %{topic} removido por %{actor}",
      "en_US" => "🗑️ Topic %{topic} deleted by %{actor}"
    },
    audit_event_logged: %{
      "pt_BR" => "📝 Evento de auditoria registrado: %{event_type}",
      "en_US" => "📝 Audit event logged: %{event_type}"
    },
    lockout_manager_started: %{
      "pt_BR" => "✅ Gerenciador de bloqueio iniciado",
      "en_US" => "✅ Lockout manager started"
    },
    closing_connections: %{
      "pt_BR" => "🔌 Fechando %{count} conexões ativas...",
      "en_US" => "🔌 Closing %{count} active connections..."
    },
    graceful_shutdown: %{
      "pt_BR" => "⏳ Iniciando shutdown gracioso...",
      "en_US" => "⏳ Starting graceful shutdown..."
    },
    fence_failed: %{
      "pt_BR" => "⚠️ Cerca do segmento %{segment_id} falhou: %{reason}; o segmento pai segue aberto",
      "en_US" => "⚠️ Fence for segment %{segment_id} failed: %{reason}; the parent stays open"
    },
    roll_fence_failed: %{
      "pt_BR" =>
        "cerca do roll do segmento %{segment_id} falhou: %{reason}; o segmento segue aberto para escrita " <>
          "e a cerca é reenviada",
      "en_US" =>
        "roll fence for segment %{segment_id} failed: %{reason}; the segment stays open for writes and the " <>
          "fence is sent again"
    },
    seal_record_failed: %{
      "pt_BR" =>
        "❌ Segmento %{segment_id} foi cercado mas o selo no control plane falhou: %{reason}; o range " <>
          "não aceita escrita até um passe de heal reconciliar",
      "en_US" =>
        "❌ Segment %{segment_id} was fenced but recording its seal failed: %{reason}; the range takes " <>
          "no write until a heal pass reconciles it"
    },
    group_flush_failed: %{
      "pt_BR" => "⚠️ Flush do group commit falhou no pipeline %{pipeline}: %{reason}",
      "en_US" => "⚠️ Group commit flush failed on pipeline %{pipeline}: %{reason}"
    },
    group_commit_needs_rf1: %{
      "pt_BR" =>
        "⚠️ MALACHI_GROUP_COMMIT=true não se aplica com MALACHI_LOG_REPLICATION_FACTOR=%{rf}: o group commit " <>
          "do broker grava só o primário, então só vale com fator 1. Para um nó único defina " <>
          "MALACHI_LOG_REPLICATION_FACTOR=1, ou use MALACHI_REPLICATION_GROUP_COMMIT=true, que agrupa o fsync " <>
          "em todas as réplicas",
      "en_US" =>
        "⚠️ MALACHI_GROUP_COMMIT=true does not apply with MALACHI_LOG_REPLICATION_FACTOR=%{rf}: broker group " <>
          "commit writes the primary alone, so it needs a factor of 1. On a single node set " <>
          "MALACHI_LOG_REPLICATION_FACTOR=1, or use MALACHI_REPLICATION_GROUP_COMMIT=true, which batches the " <>
          "fsync on every replica"
    },
    data_shards_in_memory: %{
      "pt_BR" =>
        "⚠️ MALACHI_DATA_SHARDS=%{shards} é o modo de medição: a metadata de cada shard fica só em memória " <>
          "e nada escrito sobrevive a um restart; não há orphan sweep neste modo",
      "en_US" =>
        "⚠️ MALACHI_DATA_SHARDS=%{shards} is the measurement mode: each shard's metadata lives in memory only " <>
          "and nothing written survives a restart; there is no orphan sweep in this mode"
    },
    data_shards_ignored_clustered: %{
      "pt_BR" => "⚠️ MALACHI_DATA_SHARDS é ignorado quando o control plane é clusterizado; usando 1 shard",
      "en_US" => "⚠️ MALACHI_DATA_SHARDS is ignored when the control plane is clustered; using 1 shard"
    },
    # The envelope every boot gate refuses through (Malachi.StartupRefusal): one line with a fixed,
    # searchable prefix, wrapping a detail that is a complete sentence of its own, one key per
    # operator action.
    startup_refused: %{
      "pt_BR" => "RECUSANDO INICIAR (exit 78): %{detail}",
      "en_US" => "REFUSING TO START (exit 78): %{detail}"
    },
    # Data-directory format marker (Malachi.Storage.FormatMarker).
    data_format_too_new: %{
      "pt_BR" =>
        "o marker de formato %{path} registra o formato %{format}, gravado pelo release %{written_by}, e este " <>
          "binário entende no máximo o formato %{supported}. Inicie o release %{requires} ou mais novo; " <>
          "não apague o marker, isso deixaria este binário sobrescrever dados que ele não sabe ler",
      "en_US" =>
        "the format marker %{path} records format %{format}, written by release %{written_by}, and this " <>
          "binary understands at most format %{supported}. Start release %{requires} or newer; do not " <>
          "delete the marker, that would let this binary overwrite data it cannot read"
    },
    # Log directory against the control plane (Malachi.Storage.DataDirGuard).
    data_dir_cluster_renamed: %{
      "pt_BR" =>
        "%{path} pertence ao control plane %{recorded}, e este nó (%{node}) iniciaria nele como %{cluster}. " <>
          "O anel e os membros do ra são um só por diretório ra e nome de nó, seja qual for o nome do cluster, " <>
          "então os dois control planes se misturariam e o orphan sweep poderia apagar os segmentos do " <>
          "primeiro. Volte MALACHI_LOG_CLUSTER para %{recorded}, ou forme %{cluster} com outro " <>
          "MALACHI_LOG_DATA_DIR e outro MALACHI_RA_DATA_DIR e mova os dados com um cliente",
      "en_US" =>
        "%{path} belongs to the control plane %{recorded}, and this node (%{node}) would start on it as " <>
          "%{cluster}. The ring store and the ra members are one per ra directory and node name, whatever the " <>
          "cluster is called, so the two control planes would mix and the orphan sweep could delete the " <>
          "first one's segments. Set MALACHI_LOG_CLUSTER back to %{recorded}, or form %{cluster} with another " <>
          "MALACHI_LOG_DATA_DIR and another MALACHI_RA_DATA_DIR and move the data with a client"
    },
    data_dir_cluster_marker_unreadable: %{
      "pt_BR" => "um nome ilegível (o arquivo malachi.cluster não tem exatamente uma linha cluster=<nome>)",
      "en_US" => "an unreadable name (the malachi.cluster file does not hold exactly one cluster=<name> line)"
    },
    data_dir_unknown_segments: %{
      "pt_BR" =>
        "%{path} tem %{count} diretórios de segmento (%{names}) e o control plane %{cluster} seria formado " <>
          "agora neste nó, com o nome de nó %{node}, sem histórico deles, então o orphan sweep poderia apagá-los. " <>
          "Causas: o nome do nó mudou (fixe --hostname ou RELEASE_NODE), o diretório MALACHI_RA_DATA_DIR se " <>
          "perdeu, MALACHI_LOG_CLUSTER mudou, ou os dados vêm de um release que guardava a metadata de um nó " <>
          "único em memória. Volte o nome do nó, o diretório ra ou o nome do cluster; ou defina " <>
          "MALACHI_ADOPT_ORPHANED_LOG_DIR=true para iniciar mesmo assim. Num nó único o sweep então os " <>
          "remove; num membro de cluster cujos pares ainda guardam o control plane, adotar é o caminho de " <>
          "volta normal e o sweep remove só o que nenhum dono lista",
      "en_US" =>
        "%{path} holds %{count} segment directories (%{names}) and the control plane %{cluster} would be " <>
          "formed now on this node, under the node name %{node}, with no history of them, so the orphan " <>
          "sweep could delete them. Causes: the node name changed (pin --hostname or RELEASE_NODE), the " <>
          "MALACHI_RA_DATA_DIR directory was lost, MALACHI_LOG_CLUSTER changed, or the data comes from a " <>
          "release that kept a single node's metadata in memory. Bring back the node name, the ra directory " <>
          "or the cluster name; or set MALACHI_ADOPT_ORPHANED_LOG_DIR=true to start anyway. On a single node " <>
          "the sweep then removes them; on a cluster member whose peers still hold the control plane, " <>
          "adopting is the normal way back and the sweep removes only what no owner lists"
    },
    data_dir_shrink_unsupported: %{
      "pt_BR" =>
        "o control plane %{cluster} deste nó (%{node}) registra também %{others}, e a configuração agora lista " <>
          "este nó sozinho. Encolher um cluster para um nó no lugar não é suportado: este nó voltaria com um " <>
          "grupo que não alcança quorum sem os outros. Devolva os outros nós a MALACHI_LOG_NODES; para um nó " <>
          "único, forme um control plane novo com outro MALACHI_LOG_CLUSTER, outro MALACHI_LOG_DATA_DIR e outro " <>
          "MALACHI_RA_DATA_DIR e mova os dados com um cliente",
      "en_US" =>
        "the control plane %{cluster} of this node (%{node}) also records %{others}, and the configuration now " <>
          "lists this node alone. Shrinking a cluster to one node in place is not supported: this node would " <>
          "come back with a group that reaches no quorum without the others. Put the other nodes back into " <>
          "MALACHI_LOG_NODES; for a single node, form a new control plane under another MALACHI_LOG_CLUSTER with " <>
          "another MALACHI_LOG_DATA_DIR and another MALACHI_RA_DATA_DIR and move the data with a client"
    },
    data_dir_foreign_cluster: %{
      "pt_BR" =>
        "o control plane %{cluster} deste nó (%{node}) registra só este nó, e %{peers} rodam um control plane " <>
          "com os mesmos nomes que não conta este nó: são dois control planes formados separados. Crescer um " <>
          "deles sobre o outro apagaria as réplicas de um dos dois, então nenhum dos dois inicia. Apague os " <>
          "diretórios (MALACHI_LOG_DATA_DIR e MALACHI_RA_DATA_DIR) dos nós que devem entrar no cluster do outro, " <>
          "e inicie-os de novo",
      "en_US" =>
        "the control plane %{cluster} of this node (%{node}) records this node alone, and %{peers} run a " <>
          "control plane under the same names that does not count this node: two control planes formed apart. " <>
          "Growing one over the other would delete one side's replicas, so neither starts. Wipe the directories " <>
          "(MALACHI_LOG_DATA_DIR and MALACHI_RA_DATA_DIR) of the nodes that should join the other's cluster, " <>
          "and start them again"
    },
    control_plane_awaiting_admission: %{
      "pt_BR" =>
        "este nó aguarda ser admitido no store %{store} do control plane por %{member}; ele não serve até ser " <>
          "membro de todos os stores",
      "en_US" =>
        "this node waits to be admitted into the control-plane store %{store} by %{member}; it does not serve " <>
          "until it is a member of every store"
    },
    control_plane_awaiting_formation: %{
      "pt_BR" =>
        "este nó não forma o store %{store} do control plane enquanto algum nó configurado não responde " <>
          "(o silêncio nunca forma); ele não serve até lá",
      "en_US" =>
        "this node does not form the control-plane store %{store} while some configured node does not answer " <>
          "(silence never forms); it does not serve until then"
    },
    control_plane_awaiting_leader: %{
      "pt_BR" =>
        "o membro deste nó no store %{store} do control plane nunca recebeu nada de um líder: o grupo ainda não " <>
          "elegeu nenhum; ele não serve até lá",
      "en_US" =>
        "this node's member of the control-plane store %{store} never received anything from a leader: the group has " <>
          "not elected one yet; it does not serve until then"
    },
    boot_metadata_unavailable: %{
      "pt_BR" =>
        "o store de metadados %{store} não respondeu em %{timeout}ms (%{reason}): o broker não inicia sem ele. Suba os " <>
          "demais nós configurados, ou veja a primeira formação de um cluster em docs/guides/operations.md",
      "en_US" =>
        "the metadata store %{store} did not answer within %{timeout}ms (%{reason}): the broker does not start " <>
          "without it. Start the other configured nodes, or see the first formation of a cluster in " <>
          "docs/guides/operations.md"
    },
    control_plane_awaiting_former: %{
      "pt_BR" =>
        "este nó aguarda que %{former}, o primeiro nó da lista configurada, forme o store %{store} do control plane; " <>
          "ele não serve até lá",
      "en_US" =>
        "this node waits for %{former}, the first node of the configured list, to form the control-plane store " <>
          "%{store}; it does not serve until then"
    },
    control_plane_lists_differ: %{
      "pt_BR" =>
        "o store %{store} do control plane não é formado: o nó %{node} está configurado com os nós %{nodes}, e este " <>
          "(%{self}) com %{configured}; use a mesma MALACHI_LOG_NODES em todos os nós",
      "en_US" =>
        "the control-plane store %{store} is not formed: node %{node} is configured with the nodes %{nodes}, and " <>
          "this one (%{self}) with %{configured}; use the same MALACHI_LOG_NODES on every node"
    },
    control_plane_list_unknown: %{
      "pt_BR" =>
        "o store %{store} do control plane não é formado: o nó %{node} não informou a lista de nós com que está " <>
          "configurado (inacessível, ou numa versão que não a informa)",
      "en_US" =>
        "the control-plane store %{store} is not formed: node %{node} did not answer the list of nodes it is " <>
          "configured with (unreachable, or on a release that does not answer it)"
    },
    control_plane_group_completed: %{
      "pt_BR" =>
        "o store %{store} do control plane estava com a primeira formação parada e sem nenhum dado: ela foi " <>
          "completada (membros criados em %{nodes})",
      "en_US" =>
        "the first formation of the control-plane store %{store} had stopped halfway, with nothing written to it: " <>
          "it was completed (members created on %{nodes})"
    },
    control_plane_group_held: %{
      "pt_BR" =>
        "o store %{store} do control plane não tem quórum e tem dados em %{nodes}; o grupo precisa dos membros de " <>
          "%{missing} de volta. " <>
          "Nada é alterado: veja a primeira formação de um cluster em docs/guides/operations.md",
      "en_US" =>
        "the control-plane store %{store} has no quorum and holds data on %{nodes}; it needs the members of " <>
          "%{missing} back. Nothing is changed: see the first formation of a cluster in docs/guides/operations.md"
    },
    control_plane_group_segments: %{
      "pt_BR" =>
        "o store %{store} do control plane nunca elegeu um líder (membros em %{nodes}, nenhum em %{missing}), mas há " <>
          "diretórios de segmento em %{segments}, então ele não é completado. Não apague esses diretórios: veja a " <>
          "primeira formação de um cluster em docs/guides/operations.md",
      "en_US" =>
        "the control-plane store %{store} never elected a leader (members on %{nodes}, none on %{missing}), but " <>
          "%{segments} hold segment directories, so it is not completed. Do not delete those directories: see the " <>
          "first formation of a cluster in " <>
          "docs/guides/operations.md"
    },
    control_plane_group_silent: %{
      "pt_BR" =>
        "o store %{store} do control plane está sem líder e não é completado, porque estes nós não respondem: " <>
          "%{nodes}",
      "en_US" =>
        "the control-plane store %{store} has no leader and is not completed, because these nodes do not answer: " <>
          "%{nodes}"
    },
    control_plane_group_not_voter: %{
      "pt_BR" =>
        "o store %{store} do control plane está sem líder e não é completado, porque os membros de %{nodes} ainda " <>
          "não votam: o grupo que os adicionava não tem líder entre os nós configurados",
      "en_US" =>
        "the control-plane store %{store} has no leader and is not completed, because the members on %{nodes} do " <>
          "not vote yet: the group that was adding them has no leader among the configured nodes"
    },
    control_plane_group_unread: %{
      "pt_BR" =>
        "o store %{store} do control plane está sem líder e não é completado, porque um membro ou um diretório de " <>
          "dados não pôde ser lido: %{reason}",
      "en_US" =>
        "the control-plane store %{store} has no leader and is not completed, because a member or a data directory " <>
          "could not be read: %{reason}"
    },
    control_plane_group_differs: %{
      "pt_BR" =>
        "o store %{store} do control plane está sem líder e não é completado, porque seus membros contam outros nós " <>
          "que não os configurados: %{nodes}",
      "en_US" =>
        "the control-plane store %{store} has no leader and is not completed, because its members count other nodes " <>
          "than the configured ones: %{nodes}"
    },
    control_plane_group_not_completed: %{
      "pt_BR" => "a formação do store %{store} do control plane não pôde ser completada: %{reason}",
      "en_US" => "the formation of the control-plane store %{store} could not be completed: %{reason}"
    },
    control_plane_formation_silent: %{
      "pt_BR" => "o nó %{node} não respondeu à sonda do control plane: %{reason}",
      "en_US" => "node %{node} did not answer the control-plane probe: %{reason}"
    },
    control_plane_admitted: %{
      "pt_BR" => "nó %{node} admitido no store %{store} do control plane",
      "en_US" => "node %{node} admitted into the control-plane store %{store}"
    },
    control_plane_admission_refused: %{
      "pt_BR" => "nó %{node} não admitido no store %{store} do control plane: %{reason}",
      "en_US" => "node %{node} not admitted into the control-plane store %{store}: %{reason}"
    },
    control_plane_serving: %{
      "pt_BR" => "este nó é membro de todos os stores do control plane e passa a servir",
      "en_US" => "this node is a member of every control-plane store and starts serving"
    },
    control_plane_stage: %{
      "pt_BR" => "Este nó agora é anunciado como %{stage} (target: recebe réplicas; serving: atende clientes)",
      "en_US" => "This node is now advertised as %{stage} (target: takes replicas; serving: takes clients)"
    },
    single_replica_cluster: %{
      "pt_BR" =>
        "MALACHI_LOG_REPLICATION_FACTOR=1 com %{count} nós configurados: cada segmento tem uma réplica só, e " <>
          "perder o seu nó perde os registros dele. Para crescer um nó único em cluster, reinicie cada nó com " <>
          "MALACHI_LOG_REPLICATION_FACTOR=3 (e MALACHI_GROUP_COMMIT=false, ou MALACHI_REPLICATION_GROUP_COMMIT=true)",
      "en_US" =>
        "MALACHI_LOG_REPLICATION_FACTOR=1 with %{count} configured nodes: every segment has one replica, and " <>
          "losing its node loses its records. To grow a single node into a cluster, restart every node with " <>
          "MALACHI_LOG_REPLICATION_FACTOR=3 (and MALACHI_GROUP_COMMIT=false, or MALACHI_REPLICATION_GROUP_COMMIT=true)"
    },
    data_dir_reshard_unsupported: %{
      "pt_BR" =>
        "o control plane %{cluster} já rodou sem sharding neste nó (%{node}), e MALACHI_LOG_VNODES pede " <>
          "vnodes. Converter um control plane para sharding no lugar não é suportado: o anel sharded valeria " <>
          "dali em diante e a metadata atual dos tópicos não seria mais lida, então o orphan sweep apagaria " <>
          "os segmentos deles. Nada foi gravado: remova MALACHI_LOG_VNODES para iniciar como antes. Para fazer " <>
          "sharding, forme um cluster novo com outro MALACHI_LOG_CLUSTER, outro MALACHI_LOG_DATA_DIR e outro " <>
          "MALACHI_RA_DATA_DIR (o anel é um só por diretório ra) e mova os dados com um cliente",
      "en_US" =>
        "the control plane %{cluster} already ran unsharded on this node (%{node}), and MALACHI_LOG_VNODES asks " <>
          "for vnodes. Converting a control plane to sharding in place is not supported: the sharded ring would " <>
          "rule from then on and the topics' current metadata would no longer be read, so the orphan sweep " <>
          "would delete their segments. Nothing was written: remove MALACHI_LOG_VNODES to start as before. To " <>
          "shard, form a new cluster under another MALACHI_LOG_CLUSTER with another MALACHI_LOG_DATA_DIR and " <>
          "another MALACHI_RA_DATA_DIR (there is one ring store per ra directory) and move the data with a client"
    },
    data_dir_resharded: %{
      "pt_BR" =>
        "o control plane %{cluster} rodou sem sharding neste nó (%{node}), e um anel sharded já está gravado " <>
          "para ele (por outro nó, por uma release anterior que convertia control planes no lugar, ou por " <>
          "uma release anterior neste nó sob outro MALACHI_LOG_CLUSTER no mesmo diretório ra). A " <>
          "metadata sem sharding dos tópicos não é mais lida e o anel vale mais que MALACHI_LOG_VNODES, então " <>
          "não há volta no lugar; iniciar deixaria o orphan sweep apagar os segmentos que essa metadata " <>
          "descreve. Forme o cluster de novo com outro MALACHI_LOG_CLUSTER, outro MALACHI_LOG_DATA_DIR e outro " <>
          "MALACHI_RA_DATA_DIR, e guarde os diretórios deste nó até os dados não serem mais necessários",
      "en_US" =>
        "the control plane %{cluster} ran unsharded on this node (%{node}), and a sharded ring is already " <>
          "recorded for it (by another node, by an earlier release that converted control planes in place, or by " <>
          "an earlier release on this node under another MALACHI_LOG_CLUSTER over the same ra directory). " <>
          "The topics' unsharded metadata is no longer read and the ring outranks MALACHI_LOG_VNODES, so there " <>
          "is no way back in place; starting would let the orphan sweep delete the segments that metadata " <>
          "describes. Form the cluster again under another MALACHI_LOG_CLUSTER with another " <>
          "MALACHI_LOG_DATA_DIR and another MALACHI_RA_DATA_DIR, and keep this node's directories until the " <>
          "data is no longer wanted"
    },
    data_dir_membership_unknown: %{
      "pt_BR" =>
        "o control plane %{cluster} foi iniciado neste nó (%{node}), mas o " <>
          "membro do ring store não informou a sua membership dentro de MALACHI_LOG_RING_BOOT_TIMEOUT_MS. Sem ela não dá " <>
          "para saber se este nó cresce, encolhe ou encontra um control plane formado separado. Veja o log " <>
          "do ra deste nó, ou aumente o timeout se o replay do log for longo",
      "en_US" =>
        "the control plane %{cluster} was started on this node (%{node}), but the ring store member did not report its membership within MALACHI_LOG_RING_BOOT_TIMEOUT_MS. " <>
          "Without it there is no telling whether this node grows, shrinks or meets a control plane formed " <>
          "apart. Check this node's ra log, or raise the timeout if the log replay is long"
    },
    data_dir_adopted: %{
      "pt_BR" =>
        "⚠️ MALACHI_ADOPT_ORPHANED_LOG_DIR=true: iniciando com %{count} diretórios de segmento em %{path} " <>
          "que este control plane, formado agora, não conhece (%{names}); o orphan sweep remove os que " <>
          "nenhum dono listar",
      "en_US" =>
        "⚠️ MALACHI_ADOPT_ORPHANED_LOG_DIR=true: starting with %{count} segment directories in %{path} " <>
          "that this control plane, formed now, does not know (%{names}); the orphan sweep removes the ones " <>
          "no owner lists"
    },
    data_format_marker_invalid: %{
      "pt_BR" =>
        "o marker de formato %{path} não é válido (%{reason}). Restaure-o de um backup ou de outro nó; " <>
          "o nó não inicia sem saber qual formato o diretório contém",
      "en_US" =>
        "the format marker %{path} is not valid (%{reason}). Restore it from a backup or another node; " <>
          "the node does not start without knowing which format the directory holds"
    },
    data_format_marker_io_failed: %{
      "pt_BR" =>
        "não foi possível ler ou gravar o marker de formato %{path} (%{reason}). Corrija o volume ou as " <>
          "permissões e inicie de novo",
      "en_US" =>
        "the format marker %{path} could not be read or written (%{reason}). Fix the volume or its " <>
          "permissions and start again"
    },
    # Cluster feature flags (Malachi.Cluster.ClusterFlags). A flag only ever goes from off to on, and
    # only once every node advertises the capability it names.
    cluster_flag_enabled: %{
      "pt_BR" => "flag de cluster %{flag} ligado por um operador",
      "en_US" => "cluster flag %{flag} enabled by an operator"
    },
    cluster_flag_paused: %{
      "pt_BR" => "flag de cluster %{flag} pausado por um operador",
      "en_US" => "cluster flag %{flag} paused by an operator"
    },
    cluster_flag_batch_format_warning: %{
      "pt_BR" =>
        "Ligar batch_format faz da release %{floor} o piso de rollback deste cluster, para sempre.\n" <>
          "Finalizar a versão de máquina desta release já encerrou o rollback abaixo dela. Ligar a flag\n" <>
          "também grava o piso no disco, em cada nó quando ele adota a flag (em até cerca de 30 segundos\n" <>
          "num nó em execução). A partir daí, as releases da 0.12.0 em diante que são anteriores à %{floor}\n" <>
          "recusam esse diretório de dados no boot. Releases anteriores à 0.12.0 não o conferem e não podem\n" <>
          "ser iniciadas sobre ele.\n" <>
          "Pausar a flag só interrompe novos segmentos em lote. Não baixa o piso, e a retenção apagar os\n" <>
          "segmentos em lote já escritos também não.\n" <>
          "Segmentos existentes mantêm o formato; cada range muda quando o próximo segmento dele abre.\n" <>
          "Os lotes são gravados sem compressão. Um lote com um único registro ocupa cerca de 45 bytes a\n" <>
          "mais em disco que um frame de registro (cerca de 15% para um valor de 256 bytes).",
      "en_US" =>
        "Switching batch_format on makes release %{floor} this cluster's rollback floor, for good.\n" <>
          "Finalizing the machine version of this release already ended rollback below it. Switching the\n" <>
          "flag on also records the floor on disk, on each node as it adopts the flag (within about 30\n" <>
          "seconds on a running node). From then on, releases 0.12.0 and later that are older than %{floor}\n" <>
          "refuse that data directory at boot. Releases before 0.12.0 do not check it and must not be\n" <>
          "started on it.\n" <>
          "Pausing the flag only stops new batch segments. It does not lower the floor, and neither does\n" <>
          "retention removing the batch segments already written.\n" <>
          "Existing segments keep their format; each range changes when its next segment opens.\n" <>
          "Batches are stored uncompressed. A batch holding a single record takes about 45 more bytes on\n" <>
          "disk than a record frame (about 15% for a 256 byte value)."
    },
    cluster_flag_enable_refused: %{
      "pt_BR" => "recusando ligar o flag de cluster %{flag}: %{nodes} não anunciam essa capability",
      "en_US" => "refusing to enable the cluster flag %{flag}: %{nodes} do not advertise that capability"
    },
    cluster_flag_adopted: %{
      "pt_BR" => "flag de cluster %{flag} adotado neste nó",
      "en_US" => "cluster flag %{flag} adopted on this node"
    },
    cluster_flag_adoption_failed: %{
      "pt_BR" =>
        "não foi possível adotar o flag de cluster %{flag} neste nó: %{reason}. Nova tentativa no próximo ciclo",
      "en_US" => "could not adopt the cluster flag %{flag} on this node: %{reason}. The next pass tries again"
    },
    member_incarnation_unusable: %{
      "pt_BR" =>
        "não foi possível reservar a incarnation deste nó em %{path} (%{reason}). O nó não inicia: " <>
          "subir sem ela significaria anunciar um número abaixo do que os pares lembram, e nada corrige " <>
          "isso depois, porque um nó vivo nunca é suspeitado e portanto nunca refuta. Conserte o volume, " <>
          "ou restaure o arquivo de outro backup deste mesmo nó",
      "en_US" =>
        "could not reserve this node's incarnation at %{path} (%{reason}). The node does not start: " <>
          "coming up without it would mean announcing a number below what peers remember, and nothing " <>
          "corrects that afterwards, because a live node is never suspected and so never refutes. Fix " <>
          "the volume, or restore the file from a backup of this same node"
    },
    member_incarnation_ceiling_lost: %{
      "pt_BR" =>
        "não foi possível gravar um teto de incarnation novo em %{incarnation} (%{reason}); parando o " <>
          "nó para que ele reserve outro ao subir. Seguir serviria agora e deixaria um restart futuro " <>
          "voltar abaixo do que os pares lembram, onde nada mais corrige",
      "en_US" =>
        "could not record a new incarnation ceiling at %{incarnation} (%{reason}); stopping the node so " <>
          "it reserves one it can trust on the way back up. Carrying on would serve now and let a " <>
          "future restart resume below what peers remember, where nothing corrects it"
    },
    advertised_host_missing: %{
      "pt_BR" =>
        "este nó tem peers (MALACHI_LOG_NODES) mas MALACHI_ADVERTISED_HOST não está definido: os clientes não teriam um endereço para alcançá-lo",
      "en_US" =>
        "this node has peers (MALACHI_LOG_NODES) but MALACHI_ADVERTISED_HOST is not set: clients would have no address to reach it at"
    },
    dist_refused_cookie_baked: %{
      "pt_BR" =>
        "este nó está em cluster e usa o cookie de distribuição gravado na release, igual em toda cópia da mesma imagem: defina RELEASE_COOKIE com um segredo aleatório deste deployment, por exemplo openssl rand -hex 32",
      "en_US" =>
        "this node is clustered and runs on the distribution cookie baked into the release, the same in every copy of the image: set RELEASE_COOKIE to a random secret of this deployment, for example openssl rand -hex 32"
    },
    dist_refused_cookie_committed: %{
      "pt_BR" =>
        "este nó está em cluster e o cookie de distribuição é um valor commitado no repositório do Malachi, que qualquer um pode ler: defina RELEASE_COOKIE com um segredo aleatório, por exemplo openssl rand -hex 32",
      "en_US" =>
        "this node is clustered and its distribution cookie is a value committed to the Malachi repository, which anyone can read: set RELEASE_COOKIE to a random secret, for example openssl rand -hex 32"
    },
    dist_refused_cookie_short: %{
      "pt_BR" =>
        "este nó está em cluster e o cookie de distribuição tem menos de %{min_bytes} bytes: defina RELEASE_COOKIE com um segredo aleatório, por exemplo openssl rand -hex 32",
      "en_US" =>
        "this node is clustered and its distribution cookie is shorter than %{min_bytes} bytes: set RELEASE_COOKIE to a random secret, for example openssl rand -hex 32"
    },
    dist_refused_tls_invalid: %{
      "pt_BR" => "MALACHI_DIST_TLS deve ser true, false ou não definido",
      "en_US" => "MALACHI_DIST_TLS must be true, false or unset"
    },
    dist_refused_plaintext: %{
      "pt_BR" =>
        "este nó está em cluster e a distribuição Erlang não usa TLS: rode com MALACHI_DIST_TLS=true e MALACHI_DIST_TLS_OPTFILE (veja rel/dist_tls.conf.example), ou defina MALACHI_DIST_TLS=false para aceitar a distribuição em texto puro",
      "en_US" =>
        "this node is clustered and its Erlang distribution does not run over TLS: run with MALACHI_DIST_TLS=true and MALACHI_DIST_TLS_OPTFILE (see rel/dist_tls.conf.example), or set MALACHI_DIST_TLS=false to accept plaintext distribution"
    },
    dist_refused_tls_no_optfile: %{
      "pt_BR" =>
        "este nó está em cluster e a distribuição TLS não tem arquivo de opções: passe -ssl_dist_optfile, ou MALACHI_DIST_TLS_OPTFILE numa release",
      "en_US" =>
        "this node is clustered and its TLS distribution has no options file: pass -ssl_dist_optfile, or MALACHI_DIST_TLS_OPTFILE in a release"
    },
    dist_refused_tls_unreadable: %{
      "pt_BR" =>
        "este nó está em cluster e o arquivo de opções da distribuição TLS não pôde ser lido como uma lista com server e client",
      "en_US" =>
        "this node is clustered and the options file of its TLS distribution could not be read as a list with server and client"
    },
    dist_refused_tls_unverified: %{
      "pt_BR" =>
        "este nó está em cluster e a distribuição TLS não verifica os peers: o arquivo de opções precisa de verify_peer e fail_if_no_peer_cert no server e de verify_peer no client",
      "en_US" =>
        "this node is clustered and its TLS distribution does not verify its peers: the options file needs verify_peer and fail_if_no_peer_cert on the server side and verify_peer on the client side"
    },
    dist_refused_ca_shared: %{
      "pt_BR" =>
        "este nó está em cluster e a CA da distribuição é a mesma de MALACHI_TLS_CACERTFILE, que assina certificados de clientes: qualquer um deles entraria no cluster; use uma CA própria para a distribuição",
      "en_US" =>
        "this node is clustered and its distribution CA is the one in MALACHI_TLS_CACERTFILE, which signs client certificates: any of them could join the cluster; give distribution a CA of its own"
    },
    advertised_host_loopback: %{
      "pt_BR" =>
        "este nó tem peers (MALACHI_LOG_NODES) mas MALACHI_ADVERTISED_HOST=%{host} é um endereço de loopback ou não especificado: um cliente em outra máquina discaria para si mesmo",
      "en_US" =>
        "this node has peers (MALACHI_LOG_NODES) but MALACHI_ADVERTISED_HOST=%{host} is a loopback or unspecified address: a client on another machine would dial itself"
    },
    cluster_flag_missing_capability: %{
      "pt_BR" =>
        "o cluster ligou %{flags}, que este binário não suporta; ele anuncia %{capabilities}. " <>
          "Inicie um release que suporte %{flags}. Um flag nunca volta a ser desligado, então este nó " <>
          "não pode servir até lá",
      "en_US" =>
        "the cluster has enabled %{flags}, which this binary does not support; it advertises " <>
          "%{capabilities}. Start a release that supports %{flags}. A flag is never turned back off, " <>
          "so this node cannot serve until then"
    },
    data_format_marker_created_fresh: %{
      "pt_BR" => "Marker de formato criado em %{path} (formato %{format}, diretório novo)",
      "en_US" => "Format marker created at %{path} (format %{format}, fresh directory)"
    },
    data_format_marker_created_existing: %{
      "pt_BR" =>
        "Marker de formato criado em %{path} (formato %{format}) para um diretório gravado antes do marker existir",
      "en_US" => "Format marker created at %{path} (format %{format}) for a directory written before the marker existed"
    },
    ring_env_ignored: %{
      "pt_BR" =>
        "⚠️ O anel durável (versão %{version}, %{durable} vnodes) vence MALACHI_LOG_VNODES=%{env}; " <>
          "a env foi ignorada. Veja `mix malachi.ring --show`",
      "en_US" =>
        "⚠️ The durable ring (version %{version}, %{durable} vnodes) wins over MALACHI_LOG_VNODES=%{env}; " <>
          "the environment was ignored. See `mix malachi.ring --show`"
    },
    ring_seeded: %{
      "pt_BR" => "Anel semeado a partir de MALACHI_LOG_VNODES=%{env}: nenhum anel durável existia",
      "en_US" => "Seeded the ring from MALACHI_LOG_VNODES=%{env}: no durable ring existed"
    },
    ring_seed_race_lost: %{
      "pt_BR" => "Outro nó semeou o anel primeiro (versão %{version}, %{durable} vnodes); adotando o dele",
      "en_US" => "Another node seeded the ring first (version %{version}, %{durable} vnodes); adopting it"
    },
    memory_gc_complete: %{
      "pt_BR" => "GC do sistema concluído: %{reclaimed} MB recuperados (%{before} MB -> %{after} MB)",
      "en_US" => "System GC complete: reclaimed %{reclaimed} MB (%{before} MB -> %{after} MB)"
    },
    memory_high_usage: %{
      "pt_BR" =>
        "Uso de memória alto: %{total} MB no total (processos: %{processes} MB, ETS: %{ets} MB, " <>
          "binários: %{binary} MB)",
      "en_US" =>
        "High memory usage: %{total} MB total (processes: %{processes} MB, ETS: %{ets} MB, " <>
          "binary: %{binary} MB)"
    },
    memory_top_consumers: %{
      "pt_BR" => "Maiores consumidores de memória: %{consumers}",
      "en_US" => "Top memory consumers: %{consumers}"
    },
    atom_usage_critical: %{
      "pt_BR" =>
        "CRÍTICO: tabela de atoms em %{usage}% (%{count}/%{limit}). Possível ataque de exaustão de " <>
          "atoms ou vazamento de atoms dinâmicos.",
      "en_US" =>
        "CRITICAL: Atom table usage at %{usage}% (%{count}/%{limit}). Possible atom exhaustion attack " <>
          "or dynamic atom leak."
    },
    atom_usage_warning: %{
      "pt_BR" => "ATENÇÃO: tabela de atoms em %{usage}% (%{count}/%{limit}). Monitore possíveis vazamentos de atoms.",
      "en_US" => "WARNING: Atom table usage at %{usage}% (%{count}/%{limit}). Monitor for potential atom leaks."
    },
    # Deliberately identical in both locales: this line is parsed by log shippers, and translating the
    # prefix or the payload would break them. It goes through I18n so the convention holds without
    # exception, not because the text varies.
    audit_log_line: %{
      "pt_BR" => "[AUDIT] %{json}",
      "en_US" => "[AUDIT] %{json}"
    },
    # Malachi.UnexpectedMessage: a long-lived server received something it has no clause for. `server` is
    # the server's label and `message` only the term's shape (strings are elided before this is called).
    unexpected_cast: %{
      "pt_BR" => "processo %{server} descartando cast inesperado: %{message}",
      "en_US" => "%{server} process dropping an unexpected cast: %{message}"
    },
    unexpected_info: %{
      "pt_BR" => "processo %{server} ignorando mensagem inesperada: %{message}",
      "en_US" => "%{server} process ignoring an unexpected message: %{message}"
    },
    unexpected_call: %{
      "pt_BR" => "processo %{server} respondendo {:error, :unknown_call} a uma chamada inesperada: %{message}",
      "en_US" => "%{server} process answering {:error, :unknown_call} to an unexpected call: %{message}"
    },
    # An operator-supplied setting the process that uses it could not accept (`Malachi.Config.checked/4`)
    setting_invalid: %{
      "pt_BR" => "⚠️ %{setting} não aceita o valor %{value}; usando o padrão %{default}",
      "en_US" => "⚠️ %{setting} does not accept the value %{value}; using the default %{default}"
    },
    # The rebalancing lease's timings break duration > renew deadline > retry period > 0
    # (`Malachi.Application.ensure_lease_timings/2`)
    lease_timings_invalid: %{
      "pt_BR" => "tempos do lease de rebalanceamento inválidos: %{reason}",
      "en_US" => "invalid rebalancing lease timings: %{reason}"
    },
    # The lease's margin is shorter than one membership request (`Malachi.Application.warn_short_lease_margin/1`)
    lease_margin_below_request_timeout: %{
      "pt_BR" =>
        "⚠️ MALACHI_LEASE_DURATION_MS (%{duration}) menos MALACHI_LEASE_RENEW_DEADLINE_MS (%{renew_deadline}) " <>
          "deixa %{margin} ms, menos que um pedido de membership (%{request} ms): uma mudança de membros " <>
          "enviada pouco antes do prazo pode ser aplicada depois que outro nó receber o lease",
      "en_US" =>
        "⚠️ MALACHI_LEASE_DURATION_MS (%{duration}) minus MALACHI_LEASE_RENEW_DEADLINE_MS (%{renew_deadline}) " <>
          "leaves %{margin} ms, less than one membership request (%{request} ms): a member change sent just " <>
          "before the deadline can be applied after another node has been granted the lease"
    },
    # The lease could not be handed back on shutdown (`Malachi.Application.release_lease/3`)
    lease_release_failed: %{
      "pt_BR" =>
        "⚠️ o lease de rebalanceamento não foi devolvido na fence %{fence} (%{reason}); o próximo líder " <>
          "espera ele expirar. Esperado quando o cluster inteiro para",
      "en_US" =>
        "⚠️ the rebalancing lease was not handed back at fence %{fence} (%{reason}); the next leader waits " <>
          "for it to expire. Expected when the whole cluster stops"
    },
    # The release was skipped: lease work of this node may still land (`Malachi.Cluster.LeaseWork`)
    lease_release_skipped_lease_work: %{
      "pt_BR" =>
        "lease de rebalanceamento não devolvido na fence %{fence}: um rebalance ou split deste nó ainda pode " <>
          "ser aplicado, então o lease expira normalmente",
      "en_US" =>
        "rebalancing lease not handed back at fence %{fence}: a rebalance or split of this node may still " <>
          "land, so the lease expires instead"
    },
    unexpected_messages_log_limit: %{
      "pt_BR" =>
        "processo %{server} já registrou %{limit} formatos de mensagem inesperada; os próximos são só " <>
          "contados em malachi_unexpected_messages_total",
      "en_US" =>
        "%{server} process has logged %{limit} unexpected message shapes; further ones are only counted " <>
          "in malachi_unexpected_messages_total"
    },
    scrub_metadata_unavailable: %{
      "pt_BR" => "⚠️ scrub pulou a passada: o plano de controle não respondeu (%{reason}); a próxima tenta de novo",
      "en_US" => "⚠️ the scrub skipped the pass: the control plane did not answer (%{reason}); the next one tries again"
    },
    sealed_read_failed: %{
      "pt_BR" =>
        "a leitura direta do segmento selado %{segment_id} para um consumidor falhou (%{reason}); ele segue pelo servidor de replicação",
      "en_US" =>
        "the direct read of sealed segment %{segment_id} for a consumer failed (%{reason}); it goes on through the replication server"
    },
    scrub_copy_not_sealed: %{
      "pt_BR" =>
        "scrub não conseguiu selar em disco a cópia íntegra de %{segment_id} (%{reason}); ela segue servida pelo servidor de replicação",
      "en_US" =>
        "the scrub could not seal the intact copy of %{segment_id} on disk (%{reason}); the replication server goes on serving it"
    },
    scrub_segment_damaged: %{
      "pt_BR" => "scrub encontrou %{segment_id} danificado (%{reason} no byte %{position})%{outcome}",
      "en_US" => "scrub found %{segment_id} damaged (%{reason} at byte %{position})%{outcome}"
    },
    scrub_repair_succeeded: %{
      "pt_BR" => ": reparado a partir de uma réplica íntegra",
      "en_US" => ": repaired from an intact replica"
    },
    scrub_repair_failed_refetch: %{
      "pt_BR" =>
        ": reparo FALHOU no meio do refetch (%{reason}), esta cópia fica incompleta até uma passagem posterior concluir",
      "en_US" => ": repair FAILED mid-refetch (%{reason}), this copy is incomplete until a later pass finishes it"
    },
    scrub_repair_not_done: %{
      "pt_BR" => ": NÃO reparado (%{reason}), esta cópia segue danificada e seus bytes continuam em disco",
      "en_US" => ": NOT repaired (%{reason}), this copy stays damaged and its bytes are still on disk"
    },
    replication_catchup_failed: %{
      "pt_BR" => "catch-up de %{segment_id} (%{from}..%{to}) falhou: %{reason}",
      "en_US" => "catch-up for %{segment_id} (%{from}..%{to}) failed: %{reason}"
    },
    replication_frames_refused: %{
      "pt_BR" =>
        "frames %{first}..%{last} de %{segment_id} recusados (%{reason}): nada foi gravado e esta cópia segue em serviço",
      "en_US" =>
        "frames %{first}..%{last} of %{segment_id} refused (%{reason}): nothing was written and this copy stays in service"
    },
    replication_sealed_segment_damaged: %{
      "pt_BR" =>
        "segmento %{segment_id} falhou na verificação no byte %{position} (%{reason}, %{bytes} bytes " <>
          "ilegíveis): segmento selado, esta cópia precisa de reparo a partir de uma réplica íntegra",
      "en_US" =>
        "segment %{segment_id} failed verification at byte %{position} (%{reason}, %{bytes} bytes " <>
          "unreadable): sealed segment, this copy needs repair from an intact replica"
    },
    replication_active_segment_damaged: %{
      "pt_BR" =>
        "segmento %{segment_id} falhou na verificação no byte %{position} (%{reason}, %{bytes} bytes " <>
          "ilegíveis): segmento ativo, dano depois de um frame completo",
      "en_US" =>
        "segment %{segment_id} failed verification at byte %{position} (%{reason}, %{bytes} bytes " <>
          "unreadable): active segment, damage past a complete frame"
    },
    replication_partial_write_dropped: %{
      "pt_BR" => "segmento %{segment_id} descartou %{bytes} bytes de uma escrita parcial",
      "en_US" => "segment %{segment_id} dropped %{bytes} bytes of a partial write"
    },
    replication_segment_storage_failed: %{
      "pt_BR" =>
        "a cópia do segmento %{segment_id} neste nó falhou no armazenamento (%{reason}): ela não será " <>
          "reescrita, as requisições para ela são recusadas até um restart ou delete, e a passagem de cura " <>
          "sela o segmento nas réplicas restantes e repõe esta cópia em outro broker",
      "en_US" =>
        "segment %{segment_id}'s copy on this node failed in storage (%{reason}): it will not be written " <>
          "again, requests for it are refused until a restart or delete, and the healing pass seals the " <>
          "segment on the remaining replicas and replaces this copy on another broker"
    },
    damaged_copy_measure_failed: %{
      "pt_BR" =>
        "a medição da cópia do segmento %{segment_id}, cuja cauda está danificada, falhou (%{reason}): " <>
          "a próxima passagem de cura mede de novo",
      "en_US" =>
        "measuring segment %{segment_id}'s copy, whose tail is damaged, failed (%{reason}): " <>
          "the next healing pass measures it again"
    },
    damaged_copy_work_crashed: %{
      "pt_BR" =>
        "o trabalho %{kind} sobre a cópia danificada do segmento %{segment_id} caiu (%{reason}): " <>
          "nada foi guardado, e a próxima passagem de cura pede de novo",
      "en_US" =>
        "the %{kind} work on segment %{segment_id}'s damaged copy crashed (%{reason}): " <>
          "nothing was kept, and the next healing pass asks again"
    },
    damaged_copy_release_refused: %{
      "pt_BR" =>
        "a cópia do segmento %{segment_id} não foi liberada (%{reason}): os arquivos não batem com o que o selo " <>
          "declarou perdido, e ela continua recusando leituras além do dano até mudar ou ser apagada",
      "en_US" =>
        "segment %{segment_id}'s copy was not released (%{reason}): its files do not match what its seal " <>
          "declared lost, and it keeps refusing reads past the damage until it changes or is deleted"
    },
    rotted_tail_not_sealed: %{
      "pt_BR" =>
        "o segmento de cópia única %{segment_id}, cuja cauda está danificada, não foi selado (%{reason}): " <>
          "o range continua sem aceitar escritas",
      "en_US" =>
        "single-copy segment %{segment_id}, whose tail is damaged, was not sealed (%{reason}): " <>
          "its range still takes no writes"
    },
    rotted_tail_sealing: %{
      "pt_BR" =>
        "selando o segmento de cópia única %{segment_id} em %{end_offset}, além da cauda danificada: " <>
          "%{exact} offsets perdidos com número exato e até %{ceiling} por teto, em %{stretches} trecho(s), dos " <>
          "quais %{hidden} eram legíveis e ficaram dentro de trechos juntados; os produtores passam para um " <>
          "segmento novo",
      "en_US" =>
        "sealing single-copy segment %{segment_id} at %{end_offset}, past its damaged tail: " <>
          "%{exact} offsets lost exactly and up to %{ceiling} as a ceiling, in %{stretches} stretch(es), " <>
          "%{hidden} of them readable and inside joined stretches; producers move to a new segment"
    },
    heal_repair_failed: %{
      "pt_BR" => "passagem de cura não conseguiu reparar %{count}: %{failures}",
      "en_US" => "healing pass could not repair %{count}: %{failures}"
    },
    heal_below_min_domains: %{
      "pt_BR" =>
        "a passagem de cura planejou %{count} comando(s) de cura cujo conjunto fica abaixo do mínimo de " <>
          "domínios de falha: as réplicas que sobraram e os brokers livres não o alcançam (primeiros: %{sample})",
      "en_US" =>
        "the healing pass planned %{count} heal command(s) whose replica set spans fewer than the minimum " <>
          "failure domains: the surviving replicas and the free brokers do not reach it (first: %{sample})"
    },
    heal_failed_copy_replaced: %{
      "pt_BR" =>
        "%{count} cópia(s) que falharam no armazenamento foram repostas em outro broker e apagadas de onde " <>
          "falharam: %{copies}",
      "en_US" =>
        "replaced %{count} copy(ies) that failed in storage on another broker and deleted them where they " <>
          "failed: %{copies}"
    },
    heal_orphaned_fence_reconciled: %{
      "pt_BR" =>
        "[%{label}] %{count} segmento(s) reconciliado(s) cujo store estava cercado enquanto o control plane ainda " <>
          "os chamava de ativos: %{segments}. Os ranges deles recusavam toda escrita até agora, então " <>
          "um seal de cerca que não persiste merece investigação a montante (a passagem releu o control plane %{reread_ms} ms depois de a sonda de cerca responder, a sonda levou %{probe_ms} ms, a passagem começou há %{pass_ms} ms)",
      "en_US" =>
        "[%{label}] reconciled %{count} segment(s) whose store was fenced while the control plane still called " <>
          "them active: %{segments}. Their ranges were refusing every write until now, so a fence's " <>
          "seal failing to land is worth investigating upstream (the pass re-read the control plane %{reread_ms} ms after its fence probe answered, the probe took %{probe_ms} ms, the pass started %{pass_ms} ms ago)"
    },
    heal_sealed_copy_confirm_failed: %{
      "pt_BR" =>
        "não foi possível registrar que a cópia de %{segment_id} em %{replica} " <>
          "já foi liquidada: %{reason}",
      "en_US" => "could not record that the copy of %{segment_id} on %{replica} is settled: %{reason}"
    },
    stalled_follower_catching_up: %{
      "pt_BR" =>
        "a cópia de %{segment_id} em %{replica} está parada em %{at}, atrás do primário em %{to}: " <>
          "nenhuma escrita a atualiza, então ela foi mandada buscar o que falta",
      "en_US" =>
        "the copy of %{segment_id} on %{replica} is stuck at %{at}, behind its primary at %{to}: " <>
          "no write is bringing it up to date, so it was told to catch up"
    },
    heal_repair_unreachable: %{
      "pt_BR" =>
        "não foi possível reparar a cópia de %{segment_id} em %{replica}: " <>
          "a réplica não respondeu nem aceitou a sonda",
      "en_US" =>
        "could not repair the copy of %{segment_id} on %{replica}: the replica neither answered nor accepted the probe"
    },
    replication_trim_count_unknown: %{
      "pt_BR" =>
        "não foi possível contar os registros que um corte falho removeu do segmento " <>
          "%{segment_id}: %{reason}",
      "en_US" => "could not count the records a failed trim removed from segment %{segment_id}: %{reason}"
    },
    replication_sealed_copy_trimmed: %{
      "pt_BR" => "segmento %{segment_id} descartou %{records} registro(s) além do fim selado",
      "en_US" => "dropping %{records} record(s) past the sealed end on segment %{segment_id}"
    },
    heal_sealed_copy_not_settled: %{
      "pt_BR" =>
        "%{count} cópia(s) de segmento selado não puderam ser levadas ao comprimento que o control plane " <>
          "registrou e seguem divergentes: %{copies}. Uma passagem posterior tenta de novo, mas uma " <>
          "cópia que nunca assenta guarda bytes que o selo dela exclui, ou menos registros do que o selo nomeia",
      "en_US" =>
        "could not bring %{count} sealed segment copy(ies) to the length the control plane recorded, " <>
          "and they are still divergent: %{copies}. A later pass tries again, but a copy that never " <>
          "settles is holding bytes its own seal excludes, or fewer records than its seal names"
    },
    heal_sealed_copy_recorded_below: %{
      "pt_BR" =>
        "%{count} cópia(s) de segmento selado guardam exatamente os registros do selo, mas medem mais bytes " <>
          "do que o byte_size registrado: %{copies}. O comprimento está certo, e o tamanho gravado pode ser o " <>
          "que está baixo; como um tamanho selado é imutável, nenhuma passagem consegue corrigi-lo",
      "en_US" =>
        "%{count} sealed segment copy(ies) hold exactly the records their seal names but measure more bytes " <>
          "than the recorded byte_size: %{copies}. The length is right, and the recorded size may be the low one; " <>
          "and because a sealed size is immutable no pass can correct it"
    },
    heal_orphaned_fence_unrecorded: %{
      "pt_BR" =>
        "não foi possível registrar o seal de %{count} segmento(s) cercado(s): %{segments}. Os ranges " <>
          "deles não aceitam escrita até uma passagem posterior conseguir, então o control plane é o " <>
          "lugar a olhar (a passagem releu o control plane %{reread_ms} ms depois de a sonda de cerca responder, a sonda levou %{probe_ms} ms, a passagem começou há %{pass_ms} ms)",
      "en_US" =>
        "could not record the seal for %{count} fenced segment(s): %{segments}. Their ranges take no " <>
          "write until a later pass succeeds, so the control plane is the thing to look at (the pass re-read the control plane %{reread_ms} ms after its fence probe answered, the probe took %{probe_ms} ms, the pass started %{pass_ms} ms ago)"
    },
    heal_seal_no_quorum: %{
      "pt_BR" =>
        "segmento %{segment_id} não pode ser selado para failover: %{answered} de %{replicas} réplicas " <>
          "responderam, e são precisas %{needed} para cobrir toda escrita confirmada. Seu range fica " <>
          "bloqueado para escrita até elas voltarem, porque selar em menos poderia descartar escritas já " <>
          "confirmadas",
      "en_US" =>
        "segment %{segment_id} cannot be sealed for failover: %{answered} of %{replicas} replicas " <>
          "answered, and %{needed} are needed to cover every acknowledged write. Its range is blocked for " <>
          "writes until they return, because sealing on fewer could discard acknowledged writes"
    },
    heal_pass_during_outage: %{
      "pt_BR" =>
        "passe de heal (%{label}) com o cluster desfalcado: vivos %{live}; %{active} segmento(s) ativo(s), " <>
          "%{primary_down} com o primário fora dos vivos, %{candidates} candidato(s) a failover, %{sealed} " <>
          "selado(s); %{ms} ms",
      "en_US" =>
        "heal pass (%{label}) while the cluster is short of a broker: live %{live}; %{active} active " <>
          "segment(s), %{primary_down} with their primary outside the live set, %{candidates} failover " <>
          "candidate(s), %{sealed} sealed; %{ms} ms"
    },
    heal_pass_skipped_during_outage: %{
      "pt_BR" => "passe de heal (%{label}) pulado com o cluster desfalcado: %{skip}, %{reason}; %{ms} ms",
      "en_US" => "heal pass (%{label}) skipped while the cluster is short of a broker: %{skip}, %{reason}; %{ms} ms"
    },
    heal_failover_candidate: %{
      "pt_BR" => "candidato a failover %{segment_id} (%{reason}): réplicas %{replicas}; %{outcome}",
      "en_US" => "failover candidate %{segment_id} (%{reason}): replicas %{replicas}; %{outcome}"
    },
    heal_failover_candidates_more: %{
      "pt_BR" => "e mais %{count} candidato(s) a failover neste passe",
      "en_US" => "and %{count} more failover candidate(s) in this pass"
    },
    membership_peer_left: %{
      "pt_BR" => "membership: %{peer} saiu do live set deste nó como %{status} (incarnation %{incarnation}): %{source}",
      "en_US" => "membership: %{peer} left this node's live set as %{status} (incarnation %{incarnation}): %{source}"
    },
    membership_peer_back: %{
      "pt_BR" =>
        "membership: %{peer} voltou ao live set deste nó depois de %{down_ms} ms fora " <>
          "(incarnation %{incarnation}): %{source}",
      "en_US" =>
        "membership: %{peer} is back in this node's live set after %{down_ms} ms out " <>
          "(incarnation %{incarnation}): %{source}"
    },
    membership_source_probe: %{
      "pt_BR" => "sem ack a um ping direto em %{ack_ms} ms nem por meio dos relays %{relays} em %{indirect_ms} ms",
      "en_US" => "no ack to a direct ping in %{ack_ms} ms, nor through the relays %{relays} in %{indirect_ms} ms"
    },
    membership_source_suspicion_timeout: %{
      "pt_BR" => "ainda suspeito depois de %{suspicion_ms} ms",
      "en_US" => "still suspected after %{suspicion_ms} ms"
    },
    membership_source_gossip: %{
      "pt_BR" => "pelo gossip de %{sender}",
      "en_US" => "from the gossip of %{sender}"
    },
    membership_period_late: %{
      "pt_BR" =>
        "o período de protocolo do membership rodou %{late_ms} ms atrasado (limite %{allowed_ms} ms): o servidor " <>
          "ficou ocupado ou suspenso esse tempo e não respondeu ping nenhum",
      "en_US" =>
        "the membership protocol period ran %{late_ms} ms late (limit %{allowed_ms} ms): the server was busy or " <>
          "suspended that long and answered no ping"
    },
    membership_sends_dropped: %{
      "pt_BR" =>
        "o membership descartou %{dropped} mensagem(ns) no último período porque o buffer de distribuição " <>
          "do par estava cheio: para o detector, é um ping ou ack perdido",
      "en_US" =>
        "membership dropped %{dropped} message(s) in the last period because a peer's distribution buffer " <>
          "was full: to the detector, a lost ping or ack"
    },
    membership_stalled: %{
      "pt_BR" =>
        "%{watched} ficou preso (%{kind}, %{about}), %{suppressed} linha(s) suprimida(s) desde a última; pilha: %{stack}",
      "en_US" =>
        "%{watched} was held up (%{kind}, %{about}), %{suppressed} line(s) suppressed since the last; stack: %{stack}"
    },
    segment_fenced: %{
      "pt_BR" => "segmento %{segment_id} cercado em %{end_offset} registro(s) a pedido de %{requester} via %{via}",
      "en_US" => "segment %{segment_id} fenced at %{end_offset} record(s), asked by %{requester} via %{via}"
    },
    roll_fence_sent: %{
      "pt_BR" => "rolagem do segmento %{segment_id}: cerca enviada ao primário %{primary}",
      "en_US" => "roll of segment %{segment_id}: fence sent to its primary %{primary}"
    },
    roll_seal_recorded: %{
      "pt_BR" => "rolagem do segmento %{segment_id}: selo gravado pelo vnode %{vnode}; o cache agora diz %{cached}",
      "en_US" => "roll of segment %{segment_id}: seal recorded through vnode %{vnode}; the cache now says %{cached}"
    },
    roll_fence_answered: %{
      "pt_BR" => "rolagem do segmento %{segment_id}: a cerca respondeu %{end_offset} depois de %{sends} envio(s)",
      "en_US" => "roll of segment %{segment_id}: the fence answered %{end_offset} after %{sends} send(s)"
    },
    heal_fenced: %{
      "pt_BR" => "failover cercou o segmento %{segment_id} em %{replica}: %{end_offset} registro(s)",
      "en_US" => "failover fenced segment %{segment_id} on %{replica} at %{end_offset} record(s)"
    },
    heal_fence_failed: %{
      "pt_BR" =>
        "o fence de failover do segmento %{segment_id} em %{replica} não respondeu: %{reason}; " <>
          "ele ainda pode pousar depois, e a resposta não conta para o selo",
      "en_US" =>
        "the failover fence of segment %{segment_id} on %{replica} did not answer: %{reason}; it may still " <>
          "land later, and the answer does not count toward the seal"
    },
    split_merge_fenced: %{
      "pt_BR" => "split ou merge cercou o segmento %{segment_id} em %{end_offset} registro(s)",
      "en_US" => "a split or merge fenced segment %{segment_id} at %{end_offset} record(s)"
    },
    scrub_rebuilt_sealed: %{
      "pt_BR" => "o scrubber cercou a cópia reconstruída do segmento %{segment_id} em %{end_offset} registro(s)",
      "en_US" => "the scrubber fenced the rebuilt copy of segment %{segment_id} at %{end_offset} record(s)"
    },
    roll_fence_unrecorded: %{
      "pt_BR" =>
        "o fence da rolagem do segmento %{segment_id} pousou e nenhum selo foi registrado para ele (%{why}): " <>
          "se o control plane ainda o chama de ativo, é um fence órfão que um passe de heal reconcilia",
      "en_US" =>
        "the roll fence of segment %{segment_id} landed and no seal was recorded for it (%{why}): if the " <>
          "control plane still calls it active, it is an orphaned fence a heal pass reconciles"
    },
    replica_floor_unmet: %{
      "pt_BR" =>
        "a visão de membership %{live} tem menos brokers que o piso de %{floor} réplica(s) de um segmento " <>
          "novo (fator de replicação %{replication_factor}, %{cluster_size} broker(s) configurado(s)): " <>
          "segmentos novos são recusados com insufficient_replicas até a visão voltar",
      "en_US" =>
        "the membership view %{live} holds fewer brokers than a new segment's floor of %{floor} replica(s) " <>
          "(replication factor %{replication_factor}, %{cluster_size} configured broker(s)): new segments " <>
          "are refused insufficient_replicas until the view recovers"
    },
    replica_floor_met: %{
      "pt_BR" => "a visão de membership %{live} voltou ao piso de %{floor} réplica(s): segmentos novos abrem de novo",
      "en_US" => "the membership view %{live} is back at the floor of %{floor} replica(s): new segments open again"
    },
    heal_failover_sealed: %{
      "pt_BR" =>
        "seal de failover do segmento %{segment_id} entregue ao control plane em %{length} registro(s), " <>
          "nova cabeça %{head}: %{applied}",
      "en_US" =>
        "failover seal of segment %{segment_id} handed to the control plane at %{length} record(s), new " <>
          "head %{head}: %{applied}"
    },
    auto_rebalance_plan_unavailable: %{
      "pt_BR" => "rebalanceamento automático pulou este ciclo: o plano não respondeu a tempo: %{reason}",
      "en_US" => "automatic rebalancing skipped this tick: the plan did not answer in time: %{reason}"
    },
    auto_rebalance_committed: %{
      "pt_BR" => "rebalanceamento automático aplicado: %{applied}",
      "en_US" => "auto-rebalance committed: %{applied}"
    },
    auto_rebalance_partial: %{
      "pt_BR" => "rebalanceamento automático parcial: aplicado=%{applied} falha=%{failure}",
      "en_US" => "auto-rebalance partial: applied=%{applied} failure=%{failure}"
    },
    rebalance_roles_unknown: %{
      "pt_BR" => "rebalanceamento deixou de fora %{count} vnode(s) com um membro de papel desconhecido: %{vnodes}",
      "en_US" => "rebalance left out %{count} vnode(s) with a member whose role is unknown: %{vnodes}"
    },
    vnode_coordinators_down: %{
      "pt_BR" => "coordenadores do vnode %{vnode} caíram (%{reason}); reiniciando no próximo reconcile",
      "en_US" => "vnode %{vnode} coordinators went down (%{reason}); restarting on the next reconcile"
    },
    vnode_placement_unreadable: %{
      "pt_BR" =>
        "não foi possível ler a colocação de vnodes (%{reason}); mantendo os coordenadores que este nó já roda até conseguir ler de novo",
      "en_US" =>
        "the vnode placement could not be read (%{reason}); keeping the coordinators this node already runs until it can be read again"
    },
    heal_metadata_unavailable: %{
      "pt_BR" => "passada de heal pulada: não foi possível ler a metadata (%{reason})",
      "en_US" => "heal pass skipped: the metadata could not be read (%{reason})"
    },
    heal_membership_unavailable: %{
      "pt_BR" => "passada de heal pulada: o servidor de membership não respondeu com os brokers vivos (%{reason})",
      "en_US" => "heal pass skipped: the membership server did not answer with the live brokers (%{reason})"
    },
    heal_commands_refused: %{
      "pt_BR" =>
        "passada de heal: o plano de controle recusou um comando de heal (%{reason}); os comandos depois dele foram enviados, salvo se um ficou sem resposta (registrado à parte), e o recusado é planejado de novo pela próxima passada enquanto o motivo durar (#269)",
      "en_US" =>
        "heal pass: the control plane refused a heal command (%{reason}); the commands after it were sent unless one was left unanswered (logged separately), and the refused one is planned again by the next pass while its reason lasts (#269)"
    },
    heal_commands_unapplied: %{
      "pt_BR" =>
        "passada de heal: nenhuma resposta a um comando de heal (%{reason}); os não aplicados esperam a próxima passada, e um selo de failover entre eles pode não ser planejado de novo (#269)",
      "en_US" =>
        "heal pass: no answer to a heal command (%{reason}); the ones not applied wait for the next pass, and a failover seal among them may not be planned again (#269)"
    },
    group_lag_metadata_unavailable: %{
      "pt_BR" => "lag dos consumer groups não medido: não foi possível ler a metadata (%{reason})",
      "en_US" => "consumer group lag not measured: the metadata could not be read (%{reason})"
    },
    retention_metadata_unavailable: %{
      "pt_BR" => "varredura de retenção pulada: não foi possível ler a metadata (%{reason})",
      "en_US" => "retention sweep skipped: the metadata could not be read (%{reason})"
    },
    vnode_member_repaired: %{
      "pt_BR" => "membro do vnode %{vnode} no nó %{node} reparado: o grupo volta a contar o servidor que espera",
      "en_US" => "repaired the member of vnode %{vnode} on node %{node}: its group counts the server it expects again"
    },
    vnode_member_repair_failed: %{
      "pt_BR" =>
        "não foi possível reparar o membro do vnode %{vnode} no nó %{node}: %{reason}; nova tentativa no próximo ciclo",
      "en_US" => "could not repair the member of vnode %{vnode} on node %{node}: %{reason}; retrying on the next pass"
    },
    vnode_member_repair_unavailable: %{
      "pt_BR" => "reparo dos membros dos vnodes pulado: %{reason}",
      "en_US" => "skipped repairing the vnodes' members: %{reason}"
    },
    bootstrap_marks_unknown: %{
      "pt_BR" =>
        "%{count} vnode(s) sem cluster pronto não formados: não foi possível ler quais vnodes o ring marca como formados",
      "en_US" =>
        "did not form %{count} vnode(s) whose cluster is not ready: could not read which vnodes the ring marks as formed"
    },
    bootstrap_vnode_formed_not_ready: %{
      "pt_BR" =>
        "vnode %{vnode} não está pronto e não é formado de novo: o ring o marca como formado, então seus membros existem em algum nó",
      "en_US" =>
        "vnode %{vnode} is not ready and is not formed again: the ring marks it as formed, so its members exist on some node"
    },
    bootstrap_vnode_registered: %{
      "pt_BR" => "vnode %{vnode} não está pronto e não é formado: os nós %{nodes} registram um membro dele",
      "en_US" => "vnode %{vnode} is not ready and is not formed: nodes %{nodes} register a member of it"
    },
    bootstrap_vnode_silent: %{
      "pt_BR" =>
        "vnode %{vnode} não está pronto e não é formado: os nós %{nodes} não responderam se registram um membro dele",
      "en_US" =>
        "vnode %{vnode} is not ready and is not formed: nodes %{nodes} did not answer whether they register a member of it"
    },
    bootstrap_universe_unknown: %{
      "pt_BR" =>
        "%{count} vnode(s) sem cluster pronto não formados: não foi possível ler os nós da membership que precisam responder",
      "en_US" =>
        "did not form %{count} vnode(s) whose cluster is not ready: could not read the membership nodes that must answer first"
    },
    split_new_vnode_resume_failed: %{
      "pt_BR" =>
        "o split pendente do vnode %{vnode} continua pendente: o membro registrado no nó %{node} não reiniciou: %{reason}",
      "en_US" =>
        "the pending split of vnode %{vnode} stays pending: the member registered on node %{node} did not restart: %{reason}"
    },
    split_new_vnode_stuck: %{
      "pt_BR" =>
        "o split pendente do vnode %{vnode} continua pendente há mais de %{ms} ms: o cluster do vnode novo não fica pronto",
      "en_US" =>
        "the pending split of vnode %{vnode} has stayed pending for more than %{ms} ms: the new vnode's cluster does not become ready"
    },
    ring_marks_unreadable: %{
      "pt_BR" => "marcas de vnodes formados não gravadas neste ciclo: %{reason}",
      "en_US" => "did not record the vnodes formed this pass: %{reason}"
    },
    rebalance_skipped_unformed: %{
      "pt_BR" => "rebalance deixou de fora %{count} vnode(s) que o ring ainda não marca como formados: %{vnodes}",
      "en_US" => "the rebalance left out %{count} vnode(s) the ring does not mark as formed yet: %{vnodes}"
    },
    rebalance_ring_unreadable: %{
      "pt_BR" => "rebalance sem movimentos: não foi possível ler quais vnodes o ring marca como formados",
      "en_US" => "the rebalance moves nothing: could not read which vnodes the ring marks as formed"
    },
    vnode_member_repair_probe_failed: %{
      "pt_BR" => "não foi possível ler os servidores registrados no nó %{node} para o reparo: %{reason}",
      "en_US" => "could not read the servers registered on node %{node} for the repair: %{reason}"
    },
    vnode_stray_server_removed: %{
      "pt_BR" => "servidor do vnode %{vnode} sob o uid %{uid}, que o grupo não conta mais, apagado deste nó",
      "en_US" => "deleted this node's server of vnode %{vnode} under uid %{uid}, which its group no longer counts"
    },
    vnode_stray_server_kept: %{
      "pt_BR" => "servidor do vnode %{vnode} sob o uid %{uid} mantido: %{reason}",
      "en_US" => "kept this node's server of vnode %{vnode} under uid %{uid}: %{reason}"
    },
    vnode_stray_dir_removed: %{
      "pt_BR" => "diretório %{dir} do uid %{uid}, substituído no vnode %{vnode}, removido",
      "en_US" => "removed directory %{dir} of uid %{uid}, replaced in vnode %{vnode}"
    },
    vnode_stray_dir_kept: %{
      "pt_BR" => "diretório %{dir} do uid %{uid}, substituído no vnode %{vnode}, mantido: %{reason}",
      "en_US" => "kept directory %{dir} of uid %{uid}, replaced in vnode %{vnode}: %{reason}"
    },
    vnode_stray_dir_unregistered: %{
      "pt_BR" =>
        "diretório %{dir} do vnode %{vnode} não pertence a nenhum servidor registrado neste nó; mantido para o operador",
      "en_US" =>
        "directory %{dir} of vnode %{vnode} belongs to no server registered on this node; kept for the operator"
    },
    vnode_member_resumed: %{
      "pt_BR" => "membro deste nó no vnode %{vnode} retomado a partir do log persistido",
      "en_US" => "resumed this node's member of vnode %{vnode} from its persisted log"
    },
    vnode_member_resume_failed: %{
      "pt_BR" => "não foi possível retomar o membro deste nó no vnode %{vnode}: %{reason}",
      "en_US" => "could not resume this node's member of vnode %{vnode}: %{reason}"
    },
    vnode_members_resume_raised: %{
      "pt_BR" =>
        "não foi possível retomar os membros de vnode deste nó: %{reason}; a passada segue sem retomar, com os coordenadores conforme a liderança que conseguir ler",
      "en_US" =>
        "could not resume this node's vnode members: %{reason}; the pass goes on without resuming, with the coordinators the leadership it can read calls for"
    },
    vnode_placement_recovered: %{
      "pt_BR" => "a colocação de vnodes voltou a ser legível; reconciliando os coordenadores deste nó (%{manager})",
      "en_US" => "the vnode placement is readable again; reconciling this node's coordinators (%{manager})"
    },
    ra_machine_version_unsupported: %{
      "pt_BR" =>
        "membro ra %{server} (%{machine}) parou de aplicar entradas: a versão efetiva do cluster é %{effective} e este nó suporta %{supported}; atualize o binário ou suba o pin",
      "en_US" =>
        "ra member %{server} (%{machine}) stopped applying entries: the cluster's effective version is %{effective} and this node supports %{supported}; upgrade the binary or raise the pin"
    },
    ra_machine_version_recovered: %{
      "pt_BR" => "membro ra %{server} (%{machine}) voltou a suportar a versão efetiva %{effective}",
      "en_US" => "ra member %{server} (%{machine}) supports the effective version %{effective} again"
    },
    # Malachi.BrokerServer: the control plane reconcile runs off the broker's loop, so its two ways of
    # not finishing are the only place an operator hears about them. One key each: they are different
    # failures and lead to different checks.
    broker_end_probe_task_down: %{
      "pt_BR" =>
        "⚠️ A rodada de sondas do fim dos ranges caiu (%{reason}); os ranges ainda não recuperados seguem " <>
          "recusando leituras até a rodada do próximo tick",
      "en_US" =>
        "⚠️ The pass of range end probes crashed (%{reason}); the ranges not recovered yet keep refusing " <>
          "reads until the next tick's pass"
    },
    broker_reconcile_task_down: %{
      "pt_BR" =>
        "⚠️ O reconcile do control plane caiu (%{reason}); o nó segue servindo a visão que já tem, " <>
          "que envelhece até o próximo tick conseguir ler",
      "en_US" =>
        "⚠️ The control plane reconcile crashed (%{reason}); the node keeps serving the view it already " <>
          "holds, which goes stale until a later tick manages to read"
    },
    broker_reconcile_task_timeout: %{
      "pt_BR" =>
        "⚠️ O reconcile do control plane passou de %{timeout_ms}ms e foi encerrado; alguma chamada " <>
          "remota não retornou (o bootstrap de um vnode não tem timeout próprio) e o nó segue " <>
          "servindo a visão que já tem",
      "en_US" =>
        "⚠️ The control plane reconcile overran %{timeout_ms}ms and was killed; a remote call did not " <>
          "return (a vnode bootstrap has no timeout of its own) and the node keeps serving the view it " <>
          "already holds"
    },
    ring_publish_refused_completing: %{
      "pt_BR" =>
        "⚠️ O store do anel recusou a publicação ao concluir um split interrompido do vnode %{vnode} " <>
          "(%{reason}); o anel não avançou e uma retomada do lease vai tentar de novo",
      "en_US" =>
        "⚠️ The ring store refused the publication while completing an interrupted split for vnode " <>
          "%{vnode} (%{reason}); the ring was not advanced and a later lease takeover will retry"
    },
    ring_publish_refused_clearing: %{
      "pt_BR" =>
        "⚠️ O store do anel recusou a publicação ao limpar um split abortado do vnode %{vnode} " <>
          "(%{reason}); a intenção segue registrada e uma retomada do lease vai tentar de novo",
      "en_US" =>
        "⚠️ The ring store refused the publication while clearing an aborted split for vnode %{vnode} " <>
          "(%{reason}); the intent stays recorded and a later lease takeover will retry"
    },
    split_arc_not_ceded: %{
      "pt_BR" =>
        "⚠️ O split para o vnode %{vnode} segue sem que o vnode %{source} ceda o arco: o upgrade em andamento " <>
          "não foi finalizado. Até cada nó adotar o anel novo, um commit de posição ou um tópico novo enviado " <>
          "pelo anel antigo pode ser confirmado e se perder. Finalize o upgrade antes do próximo split",
      "en_US" =>
        "⚠️ The split for vnode %{vnode} goes on without vnode %{source} ceding the arc: the rolling upgrade is " <>
          "not finalized. Until every node adopts the new ring, a position commit or a new topic sent by the " <>
          "old one may be acknowledged and lost. Finalize the upgrade before the next split"
    },
    split_stopped_lease_lost: %{
      "pt_BR" =>
        "⚠️ O split do vnode %{vnode} parou em %{step}: o lease deste nó expirou. Nada foi desfeito; " <>
          "a intenção segue registrada e o dono do lease conclui o split",
      "en_US" =>
        "⚠️ The split for vnode %{vnode} stopped at %{step}: this node's lease ran out. Nothing was undone; " <>
          "the intent stays recorded and the lease holder completes the split"
    },
    split_paused_lease_short: %{
      "pt_BR" =>
        "⚠️ O split do vnode %{vnode} parou em %{step}: o lease deste nó segue válido, mas restava menos " <>
          "do que as requisições desse passo precisam. Nada foi desfeito; o coordenador tenta concluir o split de novo",
      "en_US" =>
        "⚠️ The split for vnode %{vnode} stopped at %{step}: this node still holds the lease, but less of it " <>
          "was left than that step's requests need. Nothing was undone; the coordinator retries completing the split"
    },
    split_rollback_incomplete: %{
      "pt_BR" =>
        "⚠️ O split do vnode %{vnode} falhou (%{reason}) e o rollback deixou tópicos no vnode novo; " <>
          "a intenção segue registrada e o coordenador tenta concluir o split de novo",
      "en_US" =>
        "⚠️ The split for vnode %{vnode} failed (%{reason}) and its rollback left topics on the new vnode; " <>
          "the intent stays recorded and the coordinator retries completing the split"
    },
    ring_unseeded: %{
      "pt_BR" =>
        "O anel inicial não pôde ser gravado (%{reason}). Recusando o boot em vez de servir um anel " <>
          "que o cluster nunca aceitou; verifique se um quórum do cluster do anel está de pé",
      "en_US" =>
        "The initial ring could not be recorded (%{reason}). Refusing to boot rather than serving a " <>
          "ring the cluster never accepted; check that a quorum of the ring cluster is up"
    },
    ring_unreadable: %{
      "pt_BR" =>
        "O anel durável não pôde ser lido em %{timeout}ms (%{reason}). Recusando o boot em vez de " <>
          "servir um anel possivelmente errado; ajuste MALACHI_LOG_RING_BOOT_TIMEOUT_MS ou suba os demais nós",
      "en_US" =>
        "The durable ring could not be read within %{timeout}ms (%{reason}). Refusing to boot rather " <>
          "than serving a possibly wrong ring; raise MALACHI_LOG_RING_BOOT_TIMEOUT_MS or start the other nodes"
    },
    # Audit log translations
    audit_log_file_enabled: %{
      "pt_BR" => "Saída de auditoria em arquivo habilitada: %{path} (max: %{max_mb}MB)",
      "en_US" => "Audit log file output enabled: %{path} (max: %{max_mb}MB)"
    },
    audit_log_file_failed: %{
      "pt_BR" => "Falha ao abrir arquivo de auditoria %{path}: %{reason}",
      "en_US" => "Failed to open audit log file %{path}: %{reason}"
    },
    audit_log_stdout_enabled: %{
      "pt_BR" => "Saída de auditoria em stdout habilitada",
      "en_US" => "Audit log stdout output enabled"
    },
    console_mutation_crashed: %{
      "pt_BR" => "A mutação %{mutation} do console falhou em %{step} (audit_id %{audit_id}): %{error}",
      "en_US" => "Console mutation %{mutation} crashed in %{step} (audit_id %{audit_id}): %{error}"
    },
    audit_log_cleanup: %{
      "pt_BR" => "Limpeza de auditoria: %{count} eventos antigos removidos",
      "en_US" => "Audit log cleanup: removed %{count} old events"
    },
    audit_log_file_reopen_failed: %{
      "pt_BR" => "Falha ao reabrir arquivo de auditoria após rotação: %{reason}",
      "en_US" => "Failed to reopen audit log file after rotation: %{reason}"
    },
    # Lockout manager translations
    node_isolated: %{
      "pt_BR" =>
        "🔒 Nó sem contato com a maioria há mais de %{cutoff_ms}ms: logins recusados até ela voltar; conexões encerradas: %{connections}",
      "en_US" =>
        "🔒 Node without the majority for over %{cutoff_ms}ms: logins refused until it is back; connections closed: %{connections}"
    },
    node_isolation_ended: %{
      "pt_BR" => "🔓 Maioria alcançada de novo: logins aceitos",
      "en_US" => "🔓 Majority reached again: logins accepted"
    },
    removed_user_sessions_ended: %{
      "pt_BR" =>
        "🔒 Usuário removido '%{username}': sessões encerradas: %{sessions}; conexões encerradas: %{connections}",
      "en_US" => "🔒 Removed user '%{username}': sessions ended: %{sessions}; connections closed: %{connections}"
    },
    session_revoked_by_operator: %{
      "pt_BR" => "🔒 Sessão %{session} de '%{username}' revogada por %{actor}; conexões encerradas: %{connections}",
      "en_US" => "🔒 Session %{session} of '%{username}' revoked by %{actor}; connections closed: %{connections}"
    },
    user_sessions_revoked_by_operator: %{
      "pt_BR" => "🔒 Sessões de '%{username}' revogadas por %{actor}: %{sessions}; conexões encerradas: %{connections}",
      "en_US" => "🔒 Sessions of '%{username}' revoked by %{actor}: %{sessions}; connections closed: %{connections}"
    },
    account_unlocked_all_ips: %{
      "pt_BR" => "🔓 Conta desbloqueada para todos os IPs: '%{username}'",
      "en_US" => "🔓 Account unlocked for all IPs: '%{username}'"
    },
    account_unlocked: %{
      "pt_BR" => "🔓 Conta desbloqueada: '%{username}' (IP: %{ip})",
      "en_US" => "🔓 Account unlocked: '%{username}' (IP: %{ip})"
    },
    lockout_store_unavailable: %{
      "pt_BR" => "Store de bloqueios indisponível em %{operation}: %{reason}",
      "en_US" => "Lockout store unavailable on %{operation}: %{reason}"
    },
    # Session manager translations
    invalid_cidr_range: %{
      "pt_BR" => "Faixa CIDR inválida em trusted_proxy_ranges: %{range}",
      "en_US" => "Invalid CIDR range in trusted_proxy_ranges: %{range}"
    },
    # Config validator translations
    warning_no_admin: %{
      "pt_BR" =>
        "╔════════════════════════════════════════════════════════════╗\n║ AVISO: Nenhum usuário admin configurado                      ║\n╠════════════════════════════════════════════════════════════╣\n║ Não será possível gerenciar usuários, desbloquear contas,   ║\n║ ou realizar ações administrativas.                           ║\n║                                                              ║\n║ Configure um usuário admin:                                  ║\n║   MALACHI_ADMIN_PASS=\"<senha_forte>\"                      ║\n╚════════════════════════════════════════════════════════════╝",
      "en_US" =>
        "╔════════════════════════════════════════════════════════════╗\n║ WARNING: No admin user configured                          ║\n╠════════════════════════════════════════════════════════════╣\n║ You will not be able to manage users, unlock accounts,    ║\n║ or perform administrative actions.                         ║\n║                                                            ║\n║ Configure an admin user:                                   ║\n║   MALACHI_ADMIN_PASS=\"<strong_password>\"                 ║\n╚════════════════════════════════════════════════════════════╝"
    },
    warning_weak_passwords: %{
      "pt_BR" =>
        "⚠️  Modo desenvolvimento: Senhas fracas detectadas para usuários: %{usernames}\nAceitável em dev/test mas NÃO em produção.",
      "en_US" =>
        "⚠️  Development mode: Weak passwords detected for users: %{usernames}\nThis is acceptable in dev/test but NOT in production."
    },
    warning_short_passwords: %{
      "pt_BR" =>
        "⚠️  Modo desenvolvimento: Senhas curtas detectadas para usuários: %{usernames}\nTamanho mínimo: %{min_length} caracteres",
      "en_US" =>
        "⚠️  Development mode: Short passwords detected for users: %{usernames}\nMinimum length: %{min_length} characters"
    },
    warning_no_admin_dev: %{
      "pt_BR" => "⚠️  Modo desenvolvimento: Nenhum usuário admin configurado",
      "en_US" => "⚠️  Development mode: No admin user configured"
    },
    warning_generated_admin_ephemeral: %{
      "pt_BR" =>
        "⚠️  Admin gerado sobre um store efêmero: MALACHI_RA_DATA_DIR não está setado, então o log do " <>
          "ra fica em um diretório temporário que não sobrevive a um container recriado ou a um reboot. " <>
          "Quando ele se perde, o admin gerado vai junto e uma senha nova é gerada e logada. Aponte " <>
          "MALACHI_RA_DATA_DIR para um volume persistente.",
      "en_US" =>
        "⚠️  Generated admin on an ephemeral store: MALACHI_RA_DATA_DIR is unset, so the ra log lives in " <>
          "a temp directory that does not survive a recreated container or a reboot. When it is lost the " <>
          "generated admin goes with it and a new password is generated and logged. Point " <>
          "MALACHI_RA_DATA_DIR at a persistent volume."
    },
    # Validator translations
    # Atom monitor translations
    atom_monitor_started: %{
      "pt_BR" => "✅ AtomMonitor iniciado (intervalo: %{interval_ms}ms, alerta: %{warning}%, crítico: %{critical}%)",
      "en_US" => "✅ AtomMonitor started (interval: %{interval_ms}ms, warning: %{warning}%, critical: %{critical}%)"
    },
    # Memory monitor translations
    memory_monitor_started: %{
      "pt_BR" =>
        "✅ MemoryMonitor iniciado (intervalo: %{interval_ms}ms, GC threshold: %{gc_threshold_mb}MB, auto-GC: %{auto_gc})",
      "en_US" =>
        "✅ MemoryMonitor started (interval: %{interval_ms}ms, GC threshold: %{gc_threshold_mb}MB, auto-GC: %{auto_gc})"
    },
    # UserStore translations
    user_store_persist_error: %{
      "pt_BR" => "❌ Erro de persistência do user store: %{reason}",
      "en_US" => "❌ User store persistence error: %{reason}"
    },
    admin_password_generated: %{
      "pt_BR" =>
        "\n════════════════════════════════════════════════════════════════\n" <>
          "Uma senha de admin aleatória foi gerada no primeiro boot. ANOTE AGORA:\n" <>
          "ela é mostrada só uma vez e não pode ser recuperada:\n\n" <>
          "    usuário: %{username}\n    senha:   %{password}\n\n" <>
          "Defina MALACHI_ADMIN_PASS para usar a sua própria e pular a geração.\n" <>
          "════════════════════════════════════════════════════════════════",
      "en_US" =>
        "\n════════════════════════════════════════════════════════════════\n" <>
          "A random admin password was generated on first boot. SAVE IT NOW:\n" <>
          "it is shown only once and cannot be recovered:\n\n" <>
          "    username: %{username}\n    password: %{password}\n\n" <>
          "Set MALACHI_ADMIN_PASS to provide your own and skip generation.\n" <>
          "════════════════════════════════════════════════════════════════"
    },
    # Retention: data a consumer was moved past (Malachi.Retention.SkipReporter)
    retention_expire_call_failed: %{
      "pt_BR" =>
        "⚠️ o plano de controle não respondeu ao delete do segmento %{segment} (%{reason}); os bytes " <>
          "foram mantidos e a próxima varredura tenta de novo",
      "en_US" =>
        "⚠️ the control plane did not answer the delete of segment %{segment} (%{reason}); the bytes " <>
          "were kept and the next sweep tries again"
    },
    retention_policies_unreadable: %{
      "pt_BR" =>
        "⚠️ varredura de retenção pulada: o store de políticas não respondeu (%{reason}); expirar sob o " <>
          "limite global apagaria justamente o que a política guarda",
      "en_US" =>
        "⚠️ retention sweep skipped: the policy store did not answer (%{reason}); expiring under the " <>
          "global limit would delete exactly what the policy keeps"
    },
    retention_group_near_expiry: %{
      "pt_BR" =>
        "⚠️ o grupo %{group} do tópico %{topic} tem %{bytes} bytes não lidos e %{seconds} s até a retenção por " <>
          "idade apagar os primeiros",
      "en_US" =>
        "⚠️ group %{group} of topic %{topic} has %{bytes} unread bytes and %{seconds} s before age retention " <>
          "deletes the first of them"
    },
    retention_group_near_pin_cap: %{
      "pt_BR" =>
        "⚠️ o grupo %{group} segura %{bytes} bytes não lidos do tópico %{topic} e uma range passou de 80% de " <>
          "retention.max_pin_bytes; acima do teto, os mais antigos são apagados",
      "en_US" =>
        "⚠️ group %{group} keeps %{bytes} unread bytes of topic %{topic} and a range is over 80% of " <>
          "retention.max_pin_bytes; past the cap, the oldest are deleted"
    },
    retention_pin_overridden: %{
      "pt_BR" =>
        "⚠️ %{cap} liberou %{segments} segmentos do tópico %{topic} que um grupo da política ainda não leu; " <>
          "as próximas varreduras seguem apagando sem novo aviso",
      "en_US" =>
        "⚠️ %{cap} released %{segments} segments of topic %{topic} that a group of its policy has not read; " <>
          "later sweeps go on deleting without another warning"
    },
    backlog_full: %{
      "pt_BR" =>
        "⚠️ o tópico %{topic} recusa produce (backlog_full): o grupo %{group} tem %{bytes} bytes não lidos, acima " <>
          "de backlog_max_bytes (%{limit}); volta a aceitar quando ele ler, ou quando a política deixar de listá-lo",
      "en_US" =>
        "⚠️ topic %{topic} refuses produces (backlog_full): group %{group} has %{bytes} unread bytes, over " <>
          "backlog_max_bytes (%{limit}); it takes them again once the group reads, or its policy stops listing it"
    },
    backlog_policies_unreadable: %{
      "pt_BR" => "medição de backlog pulada: o store de políticas não respondeu (%{reason})",
      "en_US" => "backlog measurement skipped: the policy store did not answer (%{reason})"
    },
    backlog_views_unavailable: %{
      "pt_BR" => "medição de backlog pulada: o broker não respondeu (%{reason})",
      "en_US" => "backlog measurement skipped: the broker did not answer (%{reason})"
    },
    retention_orphan_removed: %{
      "pt_BR" => "🧹 varredura de órfãos recuperou %{count} diretórios de réplica: %{directories}",
      "en_US" => "🧹 the orphan sweep reclaimed %{count} replica directories: %{directories}"
    },
    retention_orphan_remove_failed: %{
      "pt_BR" => "⚠️ varredura de órfãos não conseguiu remover %{failures}; a próxima passada tenta de novo",
      "en_US" => "⚠️ the orphan sweep could not remove %{failures}; the next pass tries again"
    },
    retention_orphan_undecided: %{
      "pt_BR" =>
        "varredura de órfãos mantém %{count} diretórios que ninguém pôde confirmar (sem dono para perguntar, " <>
          "split em curso ou gravados num vnode que não é o dono): %{directories}",
      "en_US" =>
        "the orphan sweep keeps %{count} directories nobody could vouch for (no owner to ask, a split in " <>
          "flight, or written to a vnode that does not own them): %{directories}"
    },
    retention_orphan_authority_unavailable: %{
      "pt_BR" =>
        "varredura de órfãos em %{directory} parada: não obteve uma resposta completa do control plane " <>
          "(%{reason}); sem ela um diretório vivo pareceria órfão",
      "en_US" =>
        "the orphan sweep of %{directory} is holding: it did not get a complete answer from the control " <>
          "plane (%{reason}); without one a live directory would look orphaned"
    },
    retention_orphan_tracking_capped: %{
      "pt_BR" =>
        "⚠️ varredura de órfãos passou de %{limit} candidatos e parou de contar o excedente; a remoção " <>
          "deles só atrasa",
      "en_US" =>
        "⚠️ the orphan sweep passed %{limit} candidates and stopped counting the rest; their removal is " <>
          "only delayed"
    },
    retention_consumer_skipped: %{
      "pt_BR" =>
        "⚠️ O grupo %{group} no tópico %{topic} foi movido além de %{offsets} offsets que não estão mais " <>
          "armazenados (range %{range}, range de origem %{source_range}, origem %{origin}, extensão %{span}); " <>
          "%{held} outros pulos deste leitor foram contados sem linha desde a última",
      "en_US" =>
        "⚠️ Group %{group} on topic %{topic} was moved past %{offsets} offsets that are no longer stored " <>
          "(range %{range}, source range %{source_range}, origin %{origin}, span %{span}); " <>
          "%{held} more skips of this reader were counted without a line since the last one"
    },
    purge_consumer_skipped: %{
      "pt_BR" =>
        "✂️ O grupo %{group} no tópico %{topic} foi movido além de %{offsets} offsets purgados por um " <>
          "operador (range %{range}, range de origem %{source_range}, origem %{origin}, extensão %{span}); " <>
          "%{held} outros pulos deste leitor foram contados sem linha desde a última",
      "en_US" =>
        "✂️ Group %{group} on topic %{topic} was moved past %{offsets} offsets an operator purged " <>
          "(range %{range}, source range %{source_range}, origin %{origin}, span %{span}); " <>
          "%{held} more skips of this reader were counted without a line since the last one"
    },
    ttl_consumer_skipped: %{
      "pt_BR" =>
        "⌛ O grupo %{group} no tópico %{topic} foi movido além de %{offsets} offsets cujas mensagens passaram do " <>
          "TTL e foram removidas (range %{range}, range de origem %{source_range}, origem %{origin}, extensão " <>
          "%{span}); %{held} outros pulos deste leitor foram contados sem linha desde a última",
      "en_US" =>
        "⌛ Group %{group} on topic %{topic} was moved past %{offsets} offsets whose messages were past their TTL " <>
          "and were removed (range %{range}, source range %{source_range}, origin %{origin}, span %{span}); " <>
          "%{held} more skips of this reader were counted without a line since the last one"
    },
    lost_consumer_skipped: %{
      "pt_BR" =>
        "🩹 O grupo %{group} no tópico %{topic} foi movido além de %{offsets} offsets perdidos para " <>
          "dados danificados, declarados ao selar o segmento ou ilegíveis em toda cópia que respondeu (range %{range}, range de origem " <>
          "%{source_range}, origem %{origin}, extensão %{span}); %{held} outros pulos deste leitor foram " <>
          "contados sem linha desde a última",
      "en_US" =>
        "🩹 Group %{group} on topic %{topic} was moved past %{offsets} offsets lost to damaged data, " <>
          "declared when their segment was sealed or unreadable in every copy that answered (range %{range}, source range %{source_range}, origin " <>
          "%{origin}, span %{span}); %{held} more skips of this reader were counted without a line since the " <>
          "last one"
    }
  }

  # The interface catalog: every key an `/api/v1` response can carry (the `type` of a problem, and the state
  # words of the payloads), translated for the console, the terminal UI and the desktop build. The server
  # never translates these itself, since its locale is the node's and not the operator's; a client resolves
  # the key with `ui_t/3` or from the exported catalog. The values interpolate the problem's members.
  @api_texts %{
    "errors.auth.unauthenticated" => %{
      "pt_BR" => "Entre para continuar.",
      "en_US" => "Sign in to continue."
    },
    "errors.auth.invalid_credentials" => %{
      "pt_BR" => "Usuário ou senha incorretos.",
      "en_US" => "The username or password is wrong."
    },
    "errors.auth.session_expired" => %{
      "pt_BR" => "Sua sessão expirou. Entre novamente.",
      "en_US" => "Your session expired. Sign in again."
    },
    "errors.auth.session_rejected" => %{
      "pt_BR" => "Esta sessão foi recusada porque está sendo usada por outro cliente.",
      "en_US" => "This session was rejected because it is being used from another client."
    },
    "errors.auth.session_invalid" => %{
      "pt_BR" => "Esta sessão não é mais válida. Entre novamente.",
      "en_US" => "This session is no longer valid. Sign in again."
    },
    "errors.auth.token_invalid" => %{
      "pt_BR" => "Este token de API não é válido, ou foi revogado.",
      "en_US" => "This API token is not valid, or was revoked."
    },
    "errors.auth.token_expired" => %{
      "pt_BR" => "Este token de API expirou. Crie outro.",
      "en_US" => "This API token has expired. Create another one."
    },
    "errors.auth.missing_role" => %{
      "pt_BR" => "Isto exige o papel %{required_role}.",
      "en_US" => "This needs the %{required_role} role."
    },
    "errors.auth.unavailable" => %{
      "pt_BR" => "Não foi possível ler sua conta agora. Tente de novo em instantes.",
      "en_US" => "Your account could not be read right now. Try again shortly."
    },
    "errors.auth.cli_code_invalid" => %{
      "pt_BR" =>
        "Este código não vale mais, foi usado ou é de outro nó. Comece o login de novo no terminal, com o navegador e o terminal no mesmo nó.",
      "en_US" =>
        "This code has expired, was used, or belongs to another node. Start the login again in the terminal, with the browser and the terminal on the same node."
    },
    "errors.auth.terminal_cannot_approve" => %{
      "pt_BR" => "Um terminal não pode aprovar o login de outro. Aprove em um navegador.",
      "en_US" => "A terminal cannot approve another one's login. Approve it in a browser."
    },
    "errors.auth.csrf_rejected" => %{
      "pt_BR" => "Este login não veio da página de login do console. Recarregue a página e entre de novo.",
      "en_US" => "This login did not come from the console's login page. Reload the page and sign in again."
    },
    "errors.http.unsupported_media_type" => %{
      "pt_BR" => "Este endereço só aceita um corpo application/json.",
      "en_US" => "This address only takes an application/json body."
    },
    "errors.http.invalid_request" => %{
      "pt_BR" => "A requisição não é válida.",
      "en_US" => "The request is not valid."
    },
    "errors.http.not_found" => %{
      "pt_BR" => "Nada é servido neste endereço.",
      "en_US" => "Nothing is served at this address."
    },
    "errors.http.method_not_allowed" => %{
      "pt_BR" => "Este endereço não aceita esse método.",
      "en_US" => "This address does not take that method."
    },
    "errors.http.header_fields_too_large" => %{
      "pt_BR" => "Os cabeçalhos da requisição são grandes demais.",
      "en_US" => "The request headers are too large."
    },
    "errors.http.rate_limited" => %{
      "pt_BR" => "Requisições demais. Tente de novo em %{retry_after_ms} ms.",
      "en_US" => "Too many requests. Try again in %{retry_after_ms} ms."
    },
    "errors.streams.limit_reached" => %{
      "pt_BR" => "Já há %{limit} streams abertos, o máximo permitido. Feche outra aba do console e tente de novo.",
      "en_US" => "%{limit} streams are open already, the most allowed. Close another console tab and try again."
    },
    "errors.users.exists" => %{
      "pt_BR" => "Esse usuário já existe.",
      "en_US" => "That user already exists."
    },
    "errors.users.not_found" => %{
      "pt_BR" => "Esse usuário não existe.",
      "en_US" => "That user does not exist."
    },
    "errors.users.invalid_permissions" => %{
      "pt_BR" => "Essas permissões não são válidas.",
      "en_US" => "Those permissions are not valid."
    },
    "errors.users.invalid_role" => %{
      "pt_BR" => "Esse papel não é válido.",
      "en_US" => "That role is not valid."
    },
    "errors.users.persist_failed" => %{
      "pt_BR" => "Não foi possível salvar a alteração. Tente de novo em instantes.",
      "en_US" => "The change could not be saved. Try again shortly."
    },
    "errors.acls.invalid_operation" => %{
      "pt_BR" => "Essa operação de ACL não é válida.",
      "en_US" => "That ACL operation is not valid."
    },
    "errors.acls.invalid" => %{
      "pt_BR" => "Essa ACL não é válida.",
      "en_US" => "That ACL is not valid."
    },
    "errors.topics.not_found" => %{
      "pt_BR" => "O tópico %{topic} não existe.",
      "en_US" => "The topic %{topic} does not exist."
    },
    "errors.groups.not_found" => %{
      "pt_BR" => "O grupo %{group} não tem posição nem membros no tópico %{topic}.",
      "en_US" => "The group %{group} has no position or members on the topic %{topic}."
    },
    "errors.cluster.upgrade_pending" => %{
      "pt_BR" => "O cluster ainda não terminou de atualizar para uma versão que suporte isto.",
      "en_US" => "The cluster has not finished upgrading to a version that supports this."
    },
    "errors.policies.no_such_policy" => %{
      "pt_BR" => "Essa política não existe.",
      "en_US" => "That policy does not exist."
    },
    "errors.policies.no_such_topic" => %{
      "pt_BR" => "Esse tópico não existe.",
      "en_US" => "That topic does not exist."
    },
    "errors.policies.policy_in_use" => %{
      "pt_BR" => "Essa política ainda está aplicada a tópicos.",
      "en_US" => "That policy is still applied to topics."
    },
    "errors.policies.unsupported_policy_field" => %{
      "pt_BR" => "O cluster ainda não suporta o campo de política %{field}.",
      "en_US" => "The cluster does not support the policy field %{field} yet."
    },
    "errors.policies.invalid_policy_name" => %{
      "pt_BR" => "Esse nome de política não é válido.",
      "en_US" => "That policy name is not valid."
    },
    "errors.policies.invalid_topic" => %{
      "pt_BR" => "Esse nome de tópico não é válido.",
      "en_US" => "That topic name is not valid."
    },
    "errors.policies.invalid_policy" => %{
      "pt_BR" => "Essa política não é válida.",
      "en_US" => "That policy is not valid."
    },
    "errors.policies.unknown_policy_field" => %{
      "pt_BR" => "O campo de política %{field} é desconhecido.",
      "en_US" => "The policy field %{field} is unknown."
    },
    "errors.policies.invalid_policy_field" => %{
      "pt_BR" => "O campo de política %{field} tem um valor inválido.",
      "en_US" => "The policy field %{field} has an invalid value."
    },
    "errors.policies.duplicate_policy_field" => %{
      "pt_BR" => "O campo de política %{field} foi informado duas vezes.",
      "en_US" => "The policy field %{field} is given twice."
    },
    "errors.policies.missing_policy_field" => %{
      "pt_BR" => "O campo de política %{field} exige que %{required} também seja definido na mesma política.",
      "en_US" => "The policy field %{field} needs %{required} set in the same policy."
    },
    "errors.policies.timeout" => %{
      "pt_BR" => "O cluster não respondeu a tempo. Tente de novo em instantes.",
      "en_US" => "The cluster did not answer in time. Try again shortly."
    },
    "errors.http.unavailable" => %{
      "pt_BR" => "O cluster não pôde responder agora. Tente de novo em instantes.",
      "en_US" => "The cluster could not answer right now. Try again shortly."
    },
    "errors.records.forbidden" => %{
      "pt_BR" => "Você precisa do papel editor e da permissão de consumir este tópico para ler os registros dele.",
      "en_US" => "You need the editor role and the consume permission on this topic to read its records."
    },
    "errors.records.invalid_parameter" => %{
      "pt_BR" => "O parâmetro %{parameter} não é válido: %{reason}.",
      "en_US" => "The parameter %{parameter} is not valid: %{reason}."
    },
    "errors.records.invalid_cursor" => %{
      "pt_BR" => "Esse cursor não aponta para um registro deste tópico.",
      "en_US" => "That cursor does not point to a record of this topic."
    },
    "errors.records.invalid_next" => %{
      "pt_BR" => "Esse ponto de retomada não pertence a esta busca.",
      "en_US" => "That resume point does not belong to this search."
    },
    "errors.records.unknown_range" => %{
      "pt_BR" => "Esse range não existe neste tópico.",
      "en_US" => "That range does not exist in this topic."
    },
    "errors.records.too_many_ranges" => %{
      "pt_BR" => "A busca cobre ranges demais (%{reason}). Restrinja com range ou key.",
      "en_US" => "The search covers too many ranges (%{reason}). Narrow it with range or key."
    },
    "errors.records.not_found" => %{
      "pt_BR" => "Nenhum registro foi gravado nessa posição.",
      "en_US" => "No record was written at that position."
    },
    "errors.records.gone" => %{
      "pt_BR" => "Esse registro não pode mais ser lido (%{reason}).",
      "en_US" => "That record can no longer be read (%{reason})."
    },
    "errors.records.busy" => %{
      "pt_BR" => "Buscas demais em andamento (%{reason}). Tente de novo em instantes.",
      "en_US" => "Too many searches are running (%{reason}). Try again shortly."
    },
    "errors.records.unsupported_node" => %{
      "pt_BR" => "Um nó que serve este tópico roda uma versão que não lê registros.",
      "en_US" => "A node that serves this topic runs a release that cannot read records."
    },
    "errors.records.node_unavailable" => %{
      "pt_BR" => "Um nó que serve este tópico não respondeu.",
      "en_US" => "A node that serves this topic did not answer."
    },
    "errors.records.audit_unavailable" => %{
      "pt_BR" => "A leitura não pôde ser auditada, então nada foi lido.",
      "en_US" => "The read could not be audited, so nothing was read."
    },
    "errors.records.unavailable" => %{
      "pt_BR" => "Os registros deste tópico não puderam ser lidos agora. Tente de novo em instantes.",
      "en_US" => "The records of this topic could not be read right now. Try again shortly."
    },
    "errors.records.produce_forbidden" => %{
      "pt_BR" => "Você não tem permissão para produzir neste tópico.",
      "en_US" => "You are not allowed to produce to this topic."
    },
    "errors.records.backlog_full" => %{
      "pt_BR" => "O tópico passou da cota de backlog e não aceita registros até os consumidores avançarem.",
      "en_US" => "The topic is over its backlog quota and takes no records until its consumers catch up."
    },
    "errors.records.quota_too_small" => %{
      "pt_BR" => "O registro é maior do que a sua cota de publicação aceita.",
      "en_US" => "The record is larger than your publish quota ever takes."
    },
    "errors.records.publish_rate_limited" => %{
      "pt_BR" => "Sua cota de publicação acabou por enquanto; o registro não foi gravado.",
      "en_US" => "Your publish quota is spent for now; the record was not stored."
    },
    "errors.records.not_stored" => %{
      "pt_BR" =>
        "O registro não foi gravado: o tópico não pôde recebê-lo agora (%{reason}). Tente de novo em instantes.",
      "en_US" => "The record was not stored: the topic could not take it now (%{reason}). Try again shortly."
    },
    "errors.records.send_unknown" => %{
      "pt_BR" => "O registro pode ter sido gravado: procure por ele em Records antes de enviar de novo.",
      "en_US" => "The record may have been stored: look for it in Records before sending it again."
    },
    "errors.records.read_failed" => %{
      "pt_BR" => "A leitura do armazenamento falhou.",
      "en_US" => "The read from storage failed."
    },
    # The console's mutation contract (`Malachi.Console.Mutation`).
    "errors.auth.read_only_token" => %{
      "pt_BR" => "Um token de API só lê: ele não pode mudar nada.",
      "en_US" => "An API token only reads: it cannot change anything."
    },
    "errors.auth.host_rejected" => %{
      "pt_BR" => "Com a autenticação desligada, mudanças só são aceitas por localhost ou por um endereço IP.",
      "en_US" => "With authentication disabled, changes are accepted only through localhost or an IP address."
    },
    "errors.http.payload_too_large" => %{
      "pt_BR" => "O corpo da requisição é grande demais.",
      "en_US" => "The request body is too large."
    },
    "errors.http.request_timeout" => %{
      "pt_BR" => "O corpo da requisição não chegou a tempo.",
      "en_US" => "The request body did not arrive in time."
    },
    "errors.http.length_required" => %{
      "pt_BR" => "Uma alteração precisa informar o tamanho do corpo (Content-Length); corpo em partes não é aceito.",
      "en_US" => "A change must state its body's length (Content-Length); a chunked body is not accepted."
    },
    "errors.mutations.expected_required" => %{
      "pt_BR" => "Aplicar exige o estado esperado que a prévia devolveu. Faça a prévia primeiro.",
      "en_US" => "Applying needs the expected state the preview returned. Preview first."
    },
    "errors.mutations.state_changed" => %{
      "pt_BR" => "O estado mudou desde a prévia, então nada foi aplicado. Revise as mudanças e faça a prévia de novo.",
      "en_US" => "The state changed since the preview, so nothing was applied. Review the changes and preview again."
    },
    "errors.mutations.audit_unavailable" => %{
      "pt_BR" => "A mudança não pôde ser auditada, então nada foi feito.",
      "en_US" => "The change could not be audited, so nothing was done."
    },
    "errors.http.internal" => %{
      "pt_BR" => "O servidor falhou ao conferir o que mudou, e nada foi aplicado. O log do nó traz o erro.",
      "en_US" => "The server failed while checking what changed, and nothing was applied. The node's log has the error."
    },
    "errors.policies.bindings_unavailable" => %{
      "pt_BR" => "Nem todos os vnodes responderam quais tópicos usam esta política. Tente de novo em instantes.",
      "en_US" => "Not every vnode answered which topics use this policy. Try again shortly."
    },
    "errors.policies.unavailable" => %{
      "pt_BR" => "As políticas não puderam ser lidas agora. Tente de novo em instantes.",
      "en_US" => "The policies could not be read right now. Try again shortly."
    },
    "errors.ranges.not_found" => %{
      "pt_BR" => "O tópico não tem esse range.",
      "en_US" => "The topic has no such range."
    },
    "errors.ranges.not_blocked" => %{
      "pt_BR" =>
        "O range não está bloqueado: há réplicas suficientes contadas como vivas para o cluster selá-lo, ou ele já " <>
          "foi selado. Se uma delas não responde, pare o nó dela e leia de novo.",
      "en_US" =>
        "The range is not blocked: enough of its replicas count as alive for the cluster to seal it, or it is sealed " <>
          "already. If one of them does not answer, stop its node and look again."
    },
    "errors.ranges.no_survivor" => %{
      "pt_BR" => "Nenhuma réplica respondeu com uma cópia íntegra, então não há offset onde selar.",
      "en_US" => "No replica answered with an intact copy, so there is no offset to seal at."
    },
    "errors.ranges.offset_not_accepted" => %{
      "pt_BR" =>
        "O range não pode ser selado nesse offset. O aceito é o maior fim entre as cópias que responderam, ou, com o " <>
          "primário vivo, um menor que não corte nada confirmado.",
      "en_US" =>
        "The range cannot be sealed at that offset. The accepted one is the furthest end among the copies that " <>
          "answered, or, with the primary alive, a lower one that cuts nothing acknowledged."
    },
    "errors.ranges.loss_not_accepted" => %{
      "pt_BR" => "O selo pode descartar registros confirmados, e isso não foi aceito.",
      "en_US" => "The seal may discard acknowledged records, and that was not accepted."
    },
    "errors.ranges.insufficient_replicas" => %{
      "pt_BR" => "Não há nós vivos suficientes para abrir o segmento seguinte.",
      "en_US" => "Too few live nodes are left to open the next segment."
    },
    "errors.ranges.insufficient_domains" => %{
      "pt_BR" => "Os nós vivos cobrem menos domínios de falha do que a política exige para abrir o segmento seguinte.",
      "en_US" =>
        "The live nodes cover fewer failure domains than the placement policy requires to open the next segment."
    },
    "errors.ranges.seal_interrupted" => %{
      "pt_BR" =>
        "O selo parou no meio: há cópias que não aceitam mais escrita. Leia os ranges bloqueados, e se este ainda " <>
          "estiver lá, faça a prévia e o selo de novo.",
      "en_US" =>
        "The seal stopped halfway: some copies no longer take writes. Read the blocked ranges, and if this one is " <>
          "still there, preview and seal it again."
    },
    "errors.flags.not_found" => %{
      "pt_BR" => "Este nó não conhece nenhuma flag de cluster com esse nome.",
      "en_US" => "This node knows no cluster flag by that name."
    },
    "errors.flags.unsupported_nodes" => %{
      "pt_BR" => "Há nós configurados que não estão vivos ou não suportam essa flag, então ela não pode ser ligada.",
      "en_US" => "Some configured nodes are not alive or do not support that flag, so it cannot be switched on."
    },
    "errors.flags.floor_not_accepted" => %{
      "pt_BR" => "Ligar essa flag encerra o rollback abaixo de uma release, e essa release não foi aceita.",
      "en_US" => "Switching that flag on ends rollback below a release, and that release was not accepted."
    },
    "errors.flags.not_pausable" => %{
      "pt_BR" => "Essa flag não pode ser pausada: não há comportamento anterior para onde voltar.",
      "en_US" => "That flag cannot be paused: there is no older behaviour to go back to."
    },
    "errors.flags.not_enabled" => %{
      "pt_BR" => "A flag está desligada, então não há o que pausar.",
      "en_US" => "The flag is off, so there is nothing to pause."
    },
    "errors.topics.legal_hold" => %{
      "pt_BR" => "O tópico está sob retenção legal, que preserva os dados dele.",
      "en_US" => "The topic is under a legal hold, which keeps its data."
    },
    "errors.sessions.node_unavailable" => %{
      "pt_BR" =>
        "O nó que guarda esta sessão não disse se a revogou. Leia as sessões de novo, e se ela ainda estiver lá, " <>
          "repita.",
      "en_US" =>
        "The node that holds this session did not say whether it revoked it. Read the sessions again, and repeat if " <>
          "it is still there."
    },
    "errors.cluster.control_plane_unavailable" => %{
      "pt_BR" => "O plano de controle não respondeu. Leia o estado atual de novo antes de repetir.",
      "en_US" => "The control plane did not answer. Read the current state again before retrying."
    }
  }

  # With what the console's own screens say.
  @ui_translations Map.merge(Malachi.I18n.Console.texts(), @api_texts)

  @doc """
  Every key of the interface catalog: the keys an `/api/v1` response can carry, and the console's own texts.
  """
  @spec ui_keys() :: [String.t()]
  def ui_keys, do: Map.keys(@ui_translations)

  @doc """
  The interface text for `key` in `locale`, interpolating `bindings`; the key itself when the catalog has
  no entry for it, so a missing entry shows as a key rather than as nothing.

  ## Examples

      iex> Malachi.I18n.ui_t("errors.http.not_found", "en_US")
      "Nothing is served at this address."

      iex> Malachi.I18n.ui_t("errors.auth.missing_role", "pt_BR", required_role: "viewer")
      "Isto exige o papel viewer."

  """
  @spec ui_t(String.t(), String.t(), keyword()) :: String.t()
  def ui_t(key, locale, bindings \\ []) when is_binary(key) do
    case Map.get(@ui_translations, key) do
      nil -> key
      translations -> interpolate(Map.get(translations, locale) || Map.fetch!(translations, "en_US"), bindings)
    end
  end

  @doc """
  Returns the current locale.
  """
  @spec locale() :: String.t()
  def locale do
    Application.get_env(:malachi, :locale, "en_US")
  end

  @doc """
  Sets the locale at runtime.
  """
  @spec set_locale(String.t()) :: :ok
  def set_locale(new_locale) when new_locale in ["pt_BR", "en_US"] do
    Application.put_env(:malachi, :locale, new_locale)
    :ok
  end

  @doc """
  Translates a key with optional interpolation.

  ## Examples

      iex> Malachi.I18n.t(:metrics_started)
      "✅ Metrics system started"

      iex> Malachi.I18n.t(:transport_enabled, transport: "TLS", port: 4040)
      "🔒 TLS transport enabled on port 4040"
  """
  @spec t(atom(), keyword()) :: String.t()
  def t(key, bindings \\ [])

  def t(key, bindings) when is_atom(key) do
    current_locale = locale()

    case Map.get(@translations, key) do
      nil ->
        to_string(key)

      translations ->
        template = Map.get(translations, current_locale) || Map.get(translations, "en_US") || to_string(key)
        interpolate(template, bindings)
    end
  end

  @doc """
  Lists all available locales.
  """
  @spec available_locales() :: [String.t()]
  def available_locales, do: ["pt_BR", "en_US"]

  @doc """
  Lists all translation keys.
  """
  @spec keys() :: [atom()]
  def keys, do: Map.keys(@translations)

  defp interpolate(template, []), do: template

  # One pass over the template: each placeholder is replaced by its binding's value, and a value is never
  # scanned again. Replacing the bindings one after another would let a value that holds `%{other}` (a
  # topic, a group name, anything a client sent) be rewritten by a later binding, forging the line.
  # A placeholder with no binding is left as it is.
  defp interpolate(template, bindings) do
    values = Map.new(bindings, fn {key, value} -> {to_string(key), value} end)

    Regex.replace(~r/%\{(\w+)\}/, template, fn placeholder, name ->
      case Map.fetch(values, name) do
        {:ok, value} -> to_string(value)
        :error -> placeholder
      end
    end)
  end
end
