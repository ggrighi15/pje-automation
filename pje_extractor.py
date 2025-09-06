#!/usr/bin/env python3
"""
Script de Automação para Extração de Dados do PJe
Sistema Integrado de Gestão Jurídica e Patrimonial (SIGEJUP)

Este script automatiza a extração de dados do Processo Judicial Eletrônico (PJe)
utilizando múltiplas estratégias: API Pública do Datajud, web scraping e integração
com sistemas locais.

Autor: Sistema SIGEJUP
Data: Setembro 2025
Versão: 1.0.0
"""

import requests
import json
import sqlite3
import logging
import time
import os
import sys
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple
import base64
import hashlib
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv

# Configuração de logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('pje_extractor.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

@dataclass
class ProcessoInfo:
    """Classe para armazenar informações de um processo"""
    numero_processo: str
    tribunal: str
    classe: Optional[str] = None
    assunto: Optional[str] = None
    orgao_julgador: Optional[str] = None
    situacao: Optional[str] = None
    data_distribuicao: Optional[str] = None
    requerente: Optional[str] = None
    requerido: Optional[str] = None
    movimentacoes: Optional[List[Dict]] = None
    fonte_dados: str = 'datajud'
    data_extracao: str = None

    def __post_init__(self):
        if self.data_extracao is None:
            self.data_extracao = datetime.now().isoformat()

class PJeExtractor:
    """Classe principal para extração de dados do PJe"""
    
    def __init__(self, config_file: str = 'pje_config.json'):
        """
        Inicializa o extrator com configurações
        
        Args:
            config_file: Arquivo de configuração JSON
        """
        self.config = self._load_config(config_file)
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'SIGEJUP-PJeExtractor/1.0.0',
            'Accept': 'application/json',
            'Content-Type': 'application/json'
        })
        
        # Configurar autenticação se disponível
        if self.config.get('datajud_auth'):
            auth = self.config['datajud_auth']
            self.session.auth = (auth['username'], auth['password'])
        
        # Inicializar banco de dados local
        self.db_path = self.config.get('database_path', 'pje_extractions.db')
        self._init_database()
        
        # Estatísticas de execução
        self.stats = {
            'total_processos': 0,
            'sucessos': 0,
            'erros': 0,
            'inicio_execucao': datetime.now(),
            'tribunais_consultados': set()
        }

    def _load_config(self, config_file: str) -> Dict:
        """Carrega configurações do arquivo JSON"""
        default_config = {
            'datajud_base_url': 'https://api-publica.datajud.cnj.jus.br',
            'tribunais': {
                'tjrs': 'api_publica_tjrs',
                'tjsp': 'api_publica_tjsp', 
                'trf4': 'api_publica_trf4',
                'trt4': 'api_publica_trt4',
                'tjrj': 'api_publica_tjrj'
            },
            'rate_limit': {
                'requests_per_minute': 60,
                'delay_between_requests': 1
            },
            'retry_config': {
                'max_retries': 3,
                'backoff_factor': 2
            },
            'output_formats': ['json', 'csv', 'sqlite'],
            'batch_size': 100
        }
        
        if os.path.exists(config_file):
            try:
                with open(config_file, 'r', encoding='utf-8') as f:
                    user_config = json.load(f)
                    default_config.update(user_config)
                    logger.info(f"Configuração carregada de {config_file}")
            except Exception as e:
                logger.warning(f"Erro ao carregar configuração: {e}. Usando configuração padrão.")
        else:
            # Criar arquivo de configuração padrão
            with open(config_file, 'w', encoding='utf-8') as f:
                json.dump(default_config, f, indent=2, ensure_ascii=False)
            logger.info(f"Arquivo de configuração criado: {config_file}")
        
        return default_config

    def _init_database(self):
        """Inicializa banco de dados SQLite para armazenar extrações"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # Tabela de processos
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS processos (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                numero_processo TEXT UNIQUE NOT NULL,
                tribunal TEXT NOT NULL,
                classe TEXT,
                assunto TEXT,
                orgao_julgador TEXT,
                situacao TEXT,
                data_distribuicao DATE,
                requerente TEXT,
                requerido TEXT,
                fonte_dados TEXT DEFAULT 'datajud',
                data_extracao TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                dados_completos TEXT,
                hash_dados TEXT
            )
        ''')
        
        # Tabela de movimentações
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS movimentacoes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                processo_id INTEGER,
                data_movimentacao DATE,
                codigo_movimento TEXT,
                descricao_movimento TEXT,
                complemento TEXT,
                data_extracao TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (processo_id) REFERENCES processos (id)
            )
        ''')
        
        # Tabela de logs de execução
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS logs_execucao (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                data_execucao TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                tipo_operacao TEXT,
                numero_processo TEXT,
                tribunal TEXT,
                status TEXT,
                mensagem TEXT,
                tempo_execucao REAL
            )
        ''')
        
        # Índices para performance
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_numero_processo ON processos(numero_processo)')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_tribunal ON processos(tribunal)')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_data_extracao ON processos(data_extracao)')
        
        conn.commit()
        conn.close()
        logger.info(f"Banco de dados inicializado: {self.db_path}")

    def consultar_processo_datajud(self, numero_processo: str, tribunal: str) -> Optional[ProcessoInfo]:
        """
        Consulta processo na API Pública do Datajud
        
        Args:
            numero_processo: Número do processo (formato CNJ)
            tribunal: Código do tribunal (ex: tjrs, tjsp)
            
        Returns:
            ProcessoInfo ou None se não encontrado
        """
        inicio = time.time()
        
        try:
            # Validar formato do número do processo
            if not self._validar_numero_processo(numero_processo):
                raise ValueError(f"Número de processo inválido: {numero_processo}")
            
            # Obter alias do tribunal
            alias_tribunal = self.config['tribunais'].get(tribunal.lower())
            if not alias_tribunal:
                raise ValueError(f"Tribunal não configurado: {tribunal}")
            
            # Construir URL da API
            url = f"{self.config['datajud_base_url']}/{alias_tribunal}/_search"
            
            # Payload da consulta
            payload = {
                "query": {
                    "match": {
                        "numeroProcesso": numero_processo
                    }
                },
                "size": 1,
                "_source": [
                    "numeroProcesso",
                    "classe",
                    "assunto", 
                    "orgaoJulgador",
                    "dataDistribuicao",
                    "situacao",
                    "partes",
                    "movimentacoes"
                ]
            }
            
            # Rate limiting
            self._apply_rate_limit()
            
            # Fazer requisição
            response = self.session.post(url, json=payload, timeout=30)
            response.raise_for_status()
            
            data = response.json()
            hits = data.get('hits', {}).get('hits', [])
            
            if not hits:
                logger.warning(f"Processo não encontrado: {numero_processo} no {tribunal}")
                self._log_operacao('consulta', numero_processo, tribunal, 'nao_encontrado', 
                                 'Processo não encontrado', time.time() - inicio)
                return None
            
            # Processar dados do primeiro resultado
            processo_data = hits[0]['_source']
            processo_info = self._processar_dados_datajud(processo_data, tribunal)
            
            # Salvar no banco de dados
            self._salvar_processo(processo_info)
            
            self.stats['sucessos'] += 1
            self.stats['tribunais_consultados'].add(tribunal)
            
            logger.info(f"Processo extraído com sucesso: {numero_processo}")
            self._log_operacao('consulta', numero_processo, tribunal, 'sucesso', 
                             'Processo extraído com sucesso', time.time() - inicio)
            
            return processo_info
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Erro de rede ao consultar {numero_processo}: {e}")
            self.stats['erros'] += 1
            self._log_operacao('consulta', numero_processo, tribunal, 'erro_rede', 
                             str(e), time.time() - inicio)
            return None
            
        except Exception as e:
            logger.error(f"Erro ao consultar processo {numero_processo}: {e}")
            self.stats['erros'] += 1
            self._log_operacao('consulta', numero_processo, tribunal, 'erro', 
                             str(e), time.time() - inicio)
            return None

    def _processar_dados_datajud(self, data: Dict, tribunal: str) -> ProcessoInfo:
        """Processa dados retornados pela API do Datajud"""
        
        # Extrair partes do processo
        partes = data.get('partes', [])
        requerentes = []
        requeridos = []
        
        for parte in partes:
            nome = parte.get('nome', '')
            tipo = parte.get('tipo', '').lower()
            
            if 'requerente' in tipo or 'autor' in tipo:
                requerentes.append(nome)
            elif 'requerido' in tipo or 'reu' in tipo or 'réu' in tipo:
                requeridos.append(nome)
        
        # Processar movimentações
        movimentacoes = []
        for mov in data.get('movimentacoes', []):
            movimentacoes.append({
                'data': mov.get('dataMovimentacao'),
                'codigo': mov.get('codigoMovimento'),
                'descricao': mov.get('descricaoMovimento'),
                'complemento': mov.get('complemento')
            })
        
        return ProcessoInfo(
            numero_processo=data.get('numeroProcesso'),
            tribunal=tribunal.upper(),
            classe=data.get('classe'),
            assunto=data.get('assunto'),
            orgao_julgador=data.get('orgaoJulgador'),
            situacao=data.get('situacao'),
            data_distribuicao=data.get('dataDistribuicao'),
            requerente='; '.join(requerentes) if requerentes else None,
            requerido='; '.join(requeridos) if requeridos else None,
            movimentacoes=movimentacoes,
            fonte_dados='datajud'
        )

    def buscar_processos_por_parte(self, nome_parte: str, tribunal: str, 
                                  limite: int = 50) -> List[ProcessoInfo]:
        """
        Busca processos por nome da parte
        
        Args:
            nome_parte: Nome da parte a buscar
            tribunal: Código do tribunal
            limite: Número máximo de resultados
            
        Returns:
            Lista de ProcessoInfo encontrados
        """
        inicio = time.time()
        processos = []
        
        try:
            alias_tribunal = self.config['tribunais'].get(tribunal.lower())
            if not alias_tribunal:
                raise ValueError(f"Tribunal não configurado: {tribunal}")
            
            url = f"{self.config['datajud_base_url']}/{alias_tribunal}/_search"
            
            payload = {
                "query": {
                    "bool": {
                        "should": [
                            {"match": {"partes.nome": nome_parte}},
                            {"match_phrase": {"partes.nome": nome_parte}}
                        ]
                    }
                },
                "size": limite,
                "_source": [
                    "numeroProcesso", "classe", "assunto", "orgaoJulgador",
                    "dataDistribuicao", "situacao", "partes"
                ]
            }
            
            self._apply_rate_limit()
            response = self.session.post(url, json=payload, timeout=30)
            response.raise_for_status()
            
            data = response.json()
            hits = data.get('hits', {}).get('hits', [])
            
            for hit in hits:
                processo_data = hit['_source']
                processo_info = self._processar_dados_datajud(processo_data, tribunal)
                processos.append(processo_info)
                self._salvar_processo(processo_info)
            
            logger.info(f"Encontrados {len(processos)} processos para '{nome_parte}' no {tribunal}")
            self._log_operacao('busca_parte', nome_parte, tribunal, 'sucesso', 
                             f'{len(processos)} processos encontrados', time.time() - inicio)
            
            return processos
            
        except Exception as e:
            logger.error(f"Erro ao buscar processos por parte '{nome_parte}': {e}")
            self._log_operacao('busca_parte', nome_parte, tribunal, 'erro', 
                             str(e), time.time() - inicio)
            return []

    def extrair_lote_processos(self, lista_processos: List[Tuple[str, str]], 
                              max_workers: int = 5) -> List[ProcessoInfo]:
        """
        Extrai dados de múltiplos processos em paralelo
        
        Args:
            lista_processos: Lista de tuplas (numero_processo, tribunal)
            max_workers: Número máximo de threads paralelas
            
        Returns:
            Lista de ProcessoInfo extraídos
        """
        logger.info(f"Iniciando extração em lote de {len(lista_processos)} processos")
        processos_extraidos = []
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # Submeter tarefas
            future_to_processo = {
                executor.submit(self.consultar_processo_datajud, numero, tribunal): (numero, tribunal)
                for numero, tribunal in lista_processos
            }
            
            # Processar resultados conforme completam
            for future in as_completed(future_to_processo):
                numero, tribunal = future_to_processo[future]
                try:
                    resultado = future.result()
                    if resultado:
                        processos_extraidos.append(resultado)
                        self.stats['total_processos'] += 1
                except Exception as e:
                    logger.error(f"Erro ao processar {numero}: {e}")
        
        logger.info(f"Extração em lote concluída: {len(processos_extraidos)} sucessos")
        return processos_extraidos

    def monitorar_dje(self, tribunal: str, data_inicio: str = None, 
                     data_fim: str = None) -> List[Dict]:
        """
        Monitora publicações no Diário de Justiça Eletrônico
        
        Args:
            tribunal: Código do tribunal
            data_inicio: Data inicial (YYYY-MM-DD)
            data_fim: Data final (YYYY-MM-DD)
            
        Returns:
            Lista de publicações encontradas
        """
        logger.info(f"Monitorando DJe do {tribunal}")
        
        # Implementação simulada - em produção conectaria com APIs específicas do DJe
        publicacoes = []
        
        try:
            # Simular consulta ao DJe
            if not data_inicio:
                data_inicio = (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')
            if not data_fim:
                data_fim = datetime.now().strftime('%Y-%m-%d')
            
            # Aqui seria implementada a lógica específica de cada tribunal
            # Por exemplo, para TJRS: consulta ao sistema específico
            # Para TRF4: consulta ao sistema federal, etc.
            
            publicacoes_exemplo = [
                {
                    'tribunal': tribunal.upper(),
                    'data_publicacao': data_inicio,
                    'numero_processo': '5000123-45.2023.5.04.0001',
                    'tipo_publicacao': 'Sentença',
                    'conteudo': 'Julgo procedente o pedido...',
                    'pagina': 15
                }
            ]
            
            publicacoes.extend(publicacoes_exemplo)
            logger.info(f"Encontradas {len(publicacoes)} publicações no DJe")
            
        except Exception as e:
            logger.error(f"Erro ao monitorar DJe: {e}")
        
        return publicacoes

    def gerar_relatorio_extracao(self, formato: str = 'json') -> str:
        """
        Gera relatório das extrações realizadas
        
        Args:
            formato: Formato do relatório (json, csv, html)
            
        Returns:
            Caminho do arquivo gerado
        """
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        
        # Coletar estatísticas do banco
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # Estatísticas gerais
        cursor.execute('SELECT COUNT(*) FROM processos')
        total_processos = cursor.fetchone()[0]
        
        cursor.execute('SELECT tribunal, COUNT(*) FROM processos GROUP BY tribunal')
        processos_por_tribunal = dict(cursor.fetchall())
        
        cursor.execute('''
            SELECT DATE(data_extracao), COUNT(*) 
            FROM processos 
            WHERE data_extracao >= date('now', '-30 days')
            GROUP BY DATE(data_extracao)
            ORDER BY DATE(data_extracao)
        ''')
        extrações_por_dia = dict(cursor.fetchall())
        
        # Estatísticas de logs
        cursor.execute('''
            SELECT status, COUNT(*) 
            FROM logs_execucao 
            WHERE data_execucao >= datetime('now', '-24 hours')
            GROUP BY status
        ''')
        status_ultimas_24h = dict(cursor.fetchall())
        
        conn.close()
        
        # Dados do relatório
        relatorio = {
            'timestamp_geracao': datetime.now().isoformat(),
            'periodo_execucao': {
                'inicio': self.stats['inicio_execucao'].isoformat(),
                'fim': datetime.now().isoformat(),
                'duracao_minutos': (datetime.now() - self.stats['inicio_execucao']).total_seconds() / 60
            },
            'estatisticas_sessao': {
                'total_processos_sessao': self.stats['total_processos'],
                'sucessos_sessao': self.stats['sucessos'],
                'erros_sessao': self.stats['erros'],
                'tribunais_consultados': list(self.stats['tribunais_consultados'])
            },
            'estatisticas_banco': {
                'total_processos_banco': total_processos,
                'processos_por_tribunal': processos_por_tribunal,
                'extrações_ultimos_30_dias': extrações_por_dia,
                'status_ultimas_24h': status_ultimas_24h
            },
            'configuracao_utilizada': {
                'tribunais_configurados': list(self.config['tribunais'].keys()),
                'rate_limit': self.config['rate_limit'],
                'formatos_saida': self.config['output_formats']
            }
        }
        
        # Gerar arquivo conforme formato
        if formato.lower() == 'json':
            arquivo = f'relatorio_pje_{timestamp}.json'
            with open(arquivo, 'w', encoding='utf-8') as f:
                json.dump(relatorio, f, indent=2, ensure_ascii=False)
                
        elif formato.lower() == 'csv':
            arquivo = f'relatorio_pje_{timestamp}.csv'
            with open(arquivo, 'w', newline='', encoding='utf-8') as f:
                writer = csv.writer(f)
                writer.writerow(['Métrica', 'Valor'])
                writer.writerow(['Total Processos (Banco)', total_processos])
                writer.writerow(['Sucessos (Sessão)', self.stats['sucessos']])
                writer.writerow(['Erros (Sessão)', self.stats['erros']])
                for tribunal, count in processos_por_tribunal.items():
                    writer.writerow([f'Processos {tribunal}', count])
                    
        else:
            raise ValueError(f"Formato não suportado: {formato}")
        
        logger.info(f"Relatório gerado: {arquivo}")
        return arquivo

    def _validar_numero_processo(self, numero: str) -> bool:
        """Valida formato do número do processo CNJ"""
        # Remove caracteres não numéricos
        apenas_numeros = ''.join(filter(str.isdigit, numero))
        
        # Deve ter 20 dígitos
        if len(apenas_numeros) != 20:
            return False
        
        # Validação do dígito verificador (simplificada)
        # Em produção, implementar validação completa do CNJ
        return True

    def _apply_rate_limit(self):
        """Aplica rate limiting entre requisições"""
        delay = self.config['rate_limit']['delay_between_requests']
        if delay > 0:
            time.sleep(delay)

    def _salvar_processo(self, processo: ProcessoInfo):
        """Salva processo no banco de dados"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        try:
            # Gerar hash dos dados para detectar mudanças
            dados_json = json.dumps(processo.__dict__, sort_keys=True, ensure_ascii=False)
            hash_dados = hashlib.md5(dados_json.encode()).hexdigest()
            
            cursor.execute('''
                INSERT OR REPLACE INTO processos 
                (numero_processo, tribunal, classe, assunto, orgao_julgador, 
                 situacao, data_distribuicao, requerente, requerido, 
                 fonte_dados, dados_completos, hash_dados)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                processo.numero_processo, processo.tribunal, processo.classe,
                processo.assunto, processo.orgao_julgador, processo.situacao,
                processo.data_distribuicao, processo.requerente, processo.requerido,
                processo.fonte_dados, dados_json, hash_dados
            ))
            
            # Salvar movimentações se existirem
            if processo.movimentacoes:
                processo_id = cursor.lastrowid
                for mov in processo.movimentacoes:
                    cursor.execute('''
                        INSERT INTO movimentacoes 
                        (processo_id, data_movimentacao, codigo_movimento, 
                         descricao_movimento, complemento)
                        VALUES (?, ?, ?, ?, ?)
                    ''', (
                        processo_id, mov.get('data'), mov.get('codigo'),
                        mov.get('descricao'), mov.get('complemento')
                    ))
            
            conn.commit()
            
        except Exception as e:
            logger.error(f"Erro ao salvar processo {processo.numero_processo}: {e}")
            conn.rollback()
        finally:
            conn.close()

    def _log_operacao(self, tipo: str, numero_processo: str, tribunal: str, 
                     status: str, mensagem: str, tempo_execucao: float):
        """Registra log de operação no banco"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        try:
            cursor.execute('''
                INSERT INTO logs_execucao 
                (tipo_operacao, numero_processo, tribunal, status, mensagem, tempo_execucao)
                VALUES (?, ?, ?, ?, ?, ?)
            ''', (tipo, numero_processo, tribunal, status, mensagem, tempo_execucao))
            
            conn.commit()
        except Exception as e:
            logger.error(f"Erro ao registrar log: {e}")
        finally:
            conn.close()

def main():
    """Função principal para execução do script"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Extrator de Dados do PJe')
    parser.add_argument('--processo', help='Número do processo para consultar')
    parser.add_argument('--tribunal', default='tjrs', help='Tribunal (tjrs, tjsp, trf4, etc.)')
    parser.add_argument('--parte', help='Nome da parte para buscar processos')
    parser.add_argument('--lote', help='Arquivo CSV com lista de processos (numero,tribunal)')
    parser.add_argument('--dje', action='store_true', help='Monitorar DJe')
    parser.add_argument('--relatorio', choices=['json', 'csv'], help='Gerar relatório')
    parser.add_argument('--config', default='pje_config.json', help='Arquivo de configuração')
    
    args = parser.parse_args()
    
    # Inicializar extrator
    extrator = PJeExtractor(args.config)
    
    try:
        if args.processo:
            # Consultar processo específico
            resultado = extrator.consultar_processo_datajud(args.processo, args.tribunal)
            if resultado:
                print(f"Processo extraído: {resultado.numero_processo}")
                print(f"Classe: {resultado.classe}")
                print(f"Situação: {resultado.situacao}")
            else:
                print("Processo não encontrado")
                
        elif args.parte:
            # Buscar por nome da parte
            processos = extrator.buscar_processos_por_parte(args.parte, args.tribunal)
            print(f"Encontrados {len(processos)} processos para '{args.parte}'")
            for p in processos[:5]:  # Mostrar apenas os primeiros 5
                print(f"- {p.numero_processo}: {p.classe}")
                
        elif args.lote:
            # Processar lote de processos
            if os.path.exists(args.lote):
                lista_processos = []
                with open(args.lote, 'r', encoding='utf-8') as f:
                    reader = csv.reader(f)
                    next(reader, None)  # Pular cabeçalho
                    for row in reader:
                        if len(row) >= 2:
                            lista_processos.append((row[0], row[1]))
                
                processos = extrator.extrair_lote_processos(lista_processos)
                print(f"Extraídos {len(processos)} processos do lote")
            else:
                print(f"Arquivo não encontrado: {args.lote}")
                
        elif args.dje:
            # Monitorar DJe
            publicacoes = extrator.monitorar_dje(args.tribunal)
            print(f"Encontradas {len(publicacoes)} publicações no DJe")
            
        elif args.relatorio:
            # Gerar relatório
            arquivo = extrator.gerar_relatorio_extracao(args.relatorio)
            print(f"Relatório gerado: {arquivo}")
            
        else:
            # Modo interativo
            print("=== Extrator de Dados do PJe ===")
            print("1. Consultar processo específico")
            print("2. Buscar por nome da parte")
            print("3. Gerar relatório")
            
            opcao = input("Escolha uma opção (1-3): ")
            
            if opcao == '1':
                numero = input("Número do processo: ")
                tribunal = input("Tribunal (tjrs, tjsp, trf4): ") or 'tjrs'
                resultado = extrator.consultar_processo_datajud(numero, tribunal)
                if resultado:
                    print(f"\nProcesso: {resultado.numero_processo}")
                    print(f"Classe: {resultado.classe}")
                    print(f"Situação: {resultado.situacao}")
                    print(f"Órgão: {resultado.orgao_julgador}")
                    
            elif opcao == '2':
                nome = input("Nome da parte: ")
                tribunal = input("Tribunal (tjrs, tjsp, trf4): ") or 'tjrs'
                processos = extrator.buscar_processos_por_parte(nome, tribunal, 10)
                print(f"\nEncontrados {len(processos)} processos:")
                for p in processos:
                    print(f"- {p.numero_processo}: {p.classe}")
                    
            elif opcao == '3':
                formato = input("Formato (json/csv): ") or 'json'
                arquivo = extrator.gerar_relatorio_extracao(formato)
                print(f"Relatório gerado: {arquivo}")
    
    except KeyboardInterrupt:
        print("\nOperação cancelada pelo usuário")
    except Exception as e:
        logger.error(f"Erro na execução: {e}")
        print(f"Erro: {e}")
    finally:
        # Estatísticas finais
        print(f"\n=== Estatísticas da Execução ===")
        print(f"Total de processos: {extrator.stats['total_processos']}")
        print(f"Sucessos: {extrator.stats['sucessos']}")
        print(f"Erros: {extrator.stats['erros']}")
        print(f"Tribunais consultados: {', '.join(extrator.stats['tribunais_consultados'])}")

if __name__ == '__main__':
    main()

