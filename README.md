# Automação de Extração de Dados do PJe

Sistema completo de automação para extração de dados do Processo Judicial Eletrônico (PJe) utilizando a API Pública do Datajud e outras fontes.

## 🚀 Funcionalidades

- **Extração Individual**: Consulta processos específicos por número
- **Busca por Partes**: Localiza processos por nome das partes envolvidas
- **Processamento em Lote**: Extrai múltiplos processos simultaneamente
- **Monitoramento DJe**: Acompanha publicações no Diário de Justiça Eletrônico
- **Cache Inteligente**: Armazena dados localmente para otimização
- **Relatórios Detalhados**: Gera estatísticas e relatórios de execução
- **Rate Limiting**: Respeita limites de requisições das APIs
- **Logs Completos**: Rastreamento detalhado de todas as operações

## 📋 Pré-requisitos

```bash
pip install requests sqlite3 concurrent.futures
```

## ⚙️ Configuração

1. **Edite o arquivo `pje_config.json`** com suas credenciais:

```json
{
  "datajud_auth": {
    "username": "seu_usuario_datajud",
    "password": "sua_senha_datajud"
  }
}
```

2. **Configure os tribunais** que deseja consultar no mesmo arquivo.

## 🔧 Uso

### Consulta Individual
```bash
python pje_extractor.py --processo "5000123-45.2023.5.04.0001" --tribunal "trt4"
```

### Busca por Nome da Parte
```bash
python pje_extractor.py --parte "João da Silva" --tribunal "tjrs"
```

### Processamento em Lote
```bash
python pje_extractor.py --lote "exemplo_lote_processos.csv"
```

### Monitoramento DJe
```bash
python pje_extractor.py --dje --tribunal "tjrs"
```

### Geração de Relatórios
```bash
python pje_extractor.py --relatorio json
python pje_extractor.py --relatorio csv
```

### Modo Interativo
```bash
python pje_extractor.py
```

## 📊 Tribunais Suportados

- **Estaduais**: TJRS, TJSP, TJRJ, TJMG, TJPR, TJSC
- **Federais**: TRF1, TRF2, TRF3, TRF4, TRF5
- **Trabalhistas**: TRT1, TRT2, TRT3, TRT4, TRT5, TST
- **Superiores**: STJ, STF

## 🗄️ Estrutura do Banco de Dados

O sistema cria automaticamente um banco SQLite com as seguintes tabelas:

- **processos**: Dados principais dos processos
- **movimentacoes**: Histórico de movimentações
- **logs_execucao**: Logs de todas as operações

## 📈 Relatórios e Estatísticas

O sistema gera relatórios detalhados incluindo:

- Total de processos extraídos
- Taxa de sucesso/erro
- Distribuição por tribunal
- Histórico de extrações
- Performance das operações

## 🔄 Integração com GitHub

O projeto está configurado para integração com GitHub:

- Backup automático dos dados
- Versionamento de configurações
- Colaboração em equipe
- CI/CD para deploy automático

## 🛡️ Segurança e Boas Práticas

- **Rate Limiting**: Respeita limites das APIs
- **Retry Logic**: Reprocessa falhas automaticamente
- **Validação de Dados**: Verifica integridade dos dados
- **Logs de Auditoria**: Rastreia todas as operações
- **Cache Seguro**: Armazena dados com hash de verificação

## 📝 Exemplos de Uso

### Exemplo 1: Monitoramento Diário
```bash
# Script para execução diária via cron
0 8 * * * cd /path/to/pje-automation && python pje_extractor.py --dje --tribunal tjrs
```

### Exemplo 2: Extração em Massa
```python
from pje_extractor import PJeExtractor

extrator = PJeExtractor()
processos = [
    ("5000123-45.2023.5.04.0001", "trt4"),
    ("1000456-78.2023.8.21.0001", "tjrs")
]
resultados = extrator.extrair_lote_processos(processos)
```

### Exemplo 3: Integração com Sistema Existente
```python
# Integrar com sistema SIGEJUP
from pje_extractor import PJeExtractor
import requests

extrator = PJeExtractor()
processo = extrator.consultar_processo_datajud("numero", "tribunal")

# Enviar para API do SIGEJUP
requests.post("http://localhost:8000/api/processos", json=processo.__dict__)
```

## 🔧 Configurações Avançadas

### Rate Limiting Personalizado
```json
{
  "rate_limit": {
    "requests_per_minute": 30,
    "delay_between_requests": 2.0,
    "max_concurrent_requests": 3
  }
}
```

### Webhooks para Notificações
```json
{
  "webhook_config": {
    "enable_webhooks": true,
    "webhook_url": "https://seu-sistema.com/webhook/pje",
    "webhook_events": ["processo_encontrado", "erro_extracao"]
  }
}
```

## 🐛 Troubleshooting

### Erro de Autenticação
- Verifique suas credenciais no arquivo `pje_config.json`
- Confirme se tem acesso à API Pública do Datajud

### Rate Limit Excedido
- Aumente o `delay_between_requests` na configuração
- Reduza o `max_concurrent_requests`

### Processo Não Encontrado
- Verifique o formato do número do processo (20 dígitos)
- Confirme se o tribunal está correto
- Verifique se o processo existe no tribunal especificado

## 📞 Suporte

Para dúvidas ou problemas:

1. Consulte os logs em `pje_extractor.log`
2. Verifique a documentação da API do Datajud
3. Abra uma issue neste repositório

## 📄 Licença

Este projeto está licenciado sob a MIT License.

## 🤝 Contribuição

Contribuições são bem-vindas! Por favor:

1. Faça um fork do projeto
2. Crie uma branch para sua feature
3. Commit suas mudanças
4. Push para a branch
5. Abra um Pull Request

---

**Desenvolvido para o Sistema SIGEJUP**  
**Versão**: 1.0.0  
**Data**: Setembro 2025

