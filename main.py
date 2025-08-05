# ETL e Data Warehouse - Projeto Completo
# Autor: Gabriel Borges
# Descrição: Sistema completo de ETL com Data Warehouse para análise de vendas

import pandas as pd
import numpy as np
import sqlite3
import json
from datetime import datetime, timedelta
import random
import os
from typing import Dict, List, Any
import logging

# Configuração de logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('etl_log.log'),
        logging.StreamHandler()
    ]
)

class DataWarehouseETL:
    """
    Classe principal para operações de ETL e Data Warehouse
    """
    
    def __init__(self, db_path: str = "datawarehouse.db"):
        self.db_path = db_path
        self.conn = None
        self.setup_database()
    
    def setup_database(self):
        """Configura o banco de dados e cria as tabelas"""
        try:
            self.conn = sqlite3.connect(self.db_path)
            self.create_tables()
            logging.info("Database configurado com sucesso")
        except Exception as e:
            logging.error(f"Erro ao configurar database: {e}")
    
    def create_tables(self):
        """Cria as tabelas do Data Warehouse"""
        
        # Tabela de dimensão - Clientes
        dim_clientes_sql = """
        CREATE TABLE IF NOT EXISTS dim_clientes (
            cliente_id INTEGER PRIMARY KEY,
            nome VARCHAR(100),
            email VARCHAR(100),
            cidade VARCHAR(50),
            estado VARCHAR(2),
            regiao VARCHAR(20),
            segmento VARCHAR(30),
            data_cadastro DATE,
            status VARCHAR(20)
        )
        """
        
        # Tabela de dimensão - Produtos
        dim_produtos_sql = """
        CREATE TABLE IF NOT EXISTS dim_produtos (
            produto_id INTEGER PRIMARY KEY,
            nome_produto VARCHAR(100),
            categoria VARCHAR(50),
            subcategoria VARCHAR(50),
            preco_unitario DECIMAL(10,2),
            custo_unitario DECIMAL(10,2),
            fornecedor VARCHAR(50),
            data_lancamento DATE
        )
        """
        
        # Tabela de dimensão - Vendedores
        dim_vendedores_sql = """
        CREATE TABLE IF NOT EXISTS dim_vendedores (
            vendedor_id INTEGER PRIMARY KEY,
            nome VARCHAR(100),
            email VARCHAR(100),
            regiao VARCHAR(20),
            meta_mensal DECIMAL(12,2),
            comissao_percentual DECIMAL(5,2),
            data_contratacao DATE,
            status VARCHAR(20)
        )
        """
        
        # Tabela de dimensão - Tempo
        dim_tempo_sql = """
        CREATE TABLE IF NOT EXISTS dim_tempo (
            data_id INTEGER PRIMARY KEY,
            data_completa DATE,
            ano INTEGER,
            mes INTEGER,
            dia INTEGER,
            trimestre INTEGER,
            semestre INTEGER,
            dia_semana INTEGER,
            nome_mes VARCHAR(20),
            nome_dia_semana VARCHAR(20),
            eh_fim_semana BOOLEAN,
            eh_feriado BOOLEAN
        )
        """
        
        # Tabela fato - Vendas
        fato_vendas_sql = """
        CREATE TABLE IF NOT EXISTS fato_vendas (
            venda_id INTEGER PRIMARY KEY,
            cliente_id INTEGER,
            produto_id INTEGER,
            vendedor_id INTEGER,
            data_id INTEGER,
            quantidade INTEGER,
            preco_unitario DECIMAL(10,2),
            desconto_percentual DECIMAL(5,2),
            valor_desconto DECIMAL(10,2),
            valor_bruto DECIMAL(12,2),
            valor_liquido DECIMAL(12,2),
            custo_total DECIMAL(12,2),
            lucro DECIMAL(12,2),
            margem_percentual DECIMAL(5,2),
            canal_venda VARCHAR(30),
            FOREIGN KEY (cliente_id) REFERENCES dim_clientes(cliente_id),
            FOREIGN KEY (produto_id) REFERENCES dim_produtos(produto_id),
            FOREIGN KEY (vendedor_id) REFERENCES dim_vendedores(vendedor_id),
            FOREIGN KEY (data_id) REFERENCES dim_tempo(data_id)
        )
        """
        
        # Executa a criação das tabelas
        tabelas = [dim_clientes_sql, dim_produtos_sql, dim_vendedores_sql, 
                  dim_tempo_sql, fato_vendas_sql]
        
        for sql in tabelas:
            self.conn.execute(sql)
        
        self.conn.commit()
        logging.info("Tabelas criadas com sucesso")
    
    def extract_data(self) -> Dict[str, pd.DataFrame]:
        """
        Simula a extração de dados de múltiplas fontes
        Em um cenário real, isso viria de APIs, bancos de dados, arquivos, etc.
        """
        logging.info("Iniciando extração de dados...")
        
        # Dados de clientes (simulando CSV)
        clientes_data = []
        regioes = ['Norte', 'Nordeste', 'Centro-Oeste', 'Sudeste', 'Sul']
        segmentos = ['Pequena Empresa', 'Média Empresa', 'Grande Empresa', 'Corporativo']
        estados = ['SP', 'RJ', 'MG', 'RS', 'PR', 'SC', 'BA', 'GO', 'DF', 'CE']
        
        for i in range(1, 501):  # 500 clientes
            cliente = {
                'cliente_id': i,
                'nome': f'Cliente {i}',
                'email': f'cliente{i}@email.com',
                'cidade': f'Cidade {random.randint(1, 100)}',
                'estado': random.choice(estados),
                'regiao': random.choice(regioes),
                'segmento': random.choice(segmentos),
                'data_cadastro': datetime.now() - timedelta(days=random.randint(1, 1095)),
                'status': random.choice(['Ativo', 'Inativo', 'Prospect'])
            }
            clientes_data.append(cliente)
        
        # Dados de produtos (simulando API)
        produtos_data = []
        categorias = ['Eletrônicos', 'Roupas', 'Casa', 'Esportes', 'Livros', 'Saúde']
        fornecedores = ['Fornecedor A', 'Fornecedor B', 'Fornecedor C', 'Fornecedor D']
        
        for i in range(1, 101):  # 100 produtos
            preco = round(random.uniform(10, 1000), 2)
            custo = round(preco * random.uniform(0.4, 0.7), 2)
            
            produto = {
                'produto_id': i,
                'nome_produto': f'Produto {i}',
                'categoria': random.choice(categorias),
                'subcategoria': f'Sub {random.randint(1, 5)}',
                'preco_unitario': preco,
                'custo_unitario': custo,
                'fornecedor': random.choice(fornecedores),
                'data_lancamento': datetime.now() - timedelta(days=random.randint(1, 730))
            }
            produtos_data.append(produto)
        
        # Dados de vendedores (simulando banco legado)
        vendedores_data = []
        for i in range(1, 21):  # 20 vendedores
            vendedor = {
                'vendedor_id': i,
                'nome': f'Vendedor {i}',
                'email': f'vendedor{i}@empresa.com',
                'regiao': random.choice(regioes),
                'meta_mensal': round(random.uniform(50000, 200000), 2),
                'comissao_percentual': round(random.uniform(2, 8), 2),
                'data_contratacao': datetime.now() - timedelta(days=random.randint(30, 1825)),
                'status': random.choice(['Ativo', 'Licença', 'Férias'])
            }
            vendedores_data.append(vendedor)
        
        # Convertendo para DataFrames
        extracted_data = {
            'clientes': pd.DataFrame(clientes_data),
            'produtos': pd.DataFrame(produtos_data),
            'vendedores': pd.DataFrame(vendedores_data)
        }
        
        logging.info("Extração de dados concluída")
        return extracted_data
    
    def transform_data(self, raw_data: Dict[str, pd.DataFrame]) -> Dict[str, pd.DataFrame]:
        """
        Aplica transformações nos dados extraídos
        """
        logging.info("Iniciando transformação de dados...")
        
        transformed_data = {}
        
        # Transformações em clientes
        clientes_df = raw_data['clientes'].copy()
        clientes_df['data_cadastro'] = pd.to_datetime(clientes_df['data_cadastro'])
        clientes_df['nome'] = clientes_df['nome'].str.upper()
        clientes_df['email'] = clientes_df['email'].str.lower()
        transformed_data['clientes'] = clientes_df
        
        # Transformações em produtos
        produtos_df = raw_data['produtos'].copy()
        produtos_df['data_lancamento'] = pd.to_datetime(produtos_df['data_lancamento'])
        produtos_df['margem_unitaria'] = ((produtos_df['preco_unitario'] - produtos_df['custo_unitario']) / produtos_df['preco_unitario'] * 100).round(2)
        transformed_data['produtos'] = produtos_df
        
        # Transformações em vendedores
        vendedores_df = raw_data['vendedores'].copy()
        vendedores_df['data_contratacao'] = pd.to_datetime(vendedores_df['data_contratacao'])
        vendedores_df['nome'] = vendedores_df['nome'].str.upper()
        vendedores_df['tempo_empresa_dias'] = (datetime.now() - vendedores_df['data_contratacao']).dt.days
        transformed_data['vendedores'] = vendedores_df
        
        # Criação da dimensão tempo
        start_date = datetime(2022, 1, 1)
        end_date = datetime(2025, 12, 31)
        date_range = pd.date_range(start=start_date, end=end_date, freq='D')
        
        tempo_data = []
        for idx, date in enumerate(date_range):
            tempo_record = {
                'data_id': idx + 1,
                'data_completa': date,
                'ano': date.year,
                'mes': date.month,
                'dia': date.day,
                'trimestre': (date.month - 1) // 3 + 1,
                'semestre': 1 if date.month <= 6 else 2,
                'dia_semana': date.weekday() + 1,
                'nome_mes': date.strftime('%B'),
                'nome_dia_semana': date.strftime('%A'),
                'eh_fim_semana': date.weekday() >= 5,
                'eh_feriado': False  # Simplificado
            }
            tempo_data.append(tempo_record)
        
        transformed_data['tempo'] = pd.DataFrame(tempo_data)
        
        # Geração de dados de vendas (fato)
        vendas_data = []
        produtos_list = transformed_data['produtos']['produto_id'].tolist()
        clientes_list = transformed_data['clientes']['cliente_id'].tolist()
        vendedores_list = transformed_data['vendedores']['vendedor_id'].tolist()
        
        for i in range(1, 10001):  # 10.000 vendas
            produto_id = random.choice(produtos_list)
            cliente_id = random.choice(clientes_list)
            vendedor_id = random.choice(vendedores_list)
            data_venda = datetime.now() - timedelta(days=random.randint(1, 365))
            
            # Busca informações do produto
            produto_info = transformed_data['produtos'][transformed_data['produtos']['produto_id'] == produto_id].iloc[0]
            
            quantidade = random.randint(1, 20)
            preco_unitario = produto_info['preco_unitario']
            desconto_percentual = round(random.uniform(0, 20), 2)
            
            valor_bruto = quantidade * preco_unitario
            valor_desconto = valor_bruto * (desconto_percentual / 100)
            valor_liquido = valor_bruto - valor_desconto
            custo_total = quantidade * produto_info['custo_unitario']
            lucro = valor_liquido - custo_total
            margem_percentual = (lucro / valor_liquido * 100) if valor_liquido > 0 else 0
            
            # Encontra o data_id correspondente
            data_id = transformed_data['tempo'][transformed_data['tempo']['data_completa'].dt.date == data_venda.date()]['data_id'].iloc[0]
            
            venda = {
                'venda_id': i,
                'cliente_id': cliente_id,
                'produto_id': produto_id,
                'vendedor_id': vendedor_id,
                'data_id': data_id,
                'quantidade': quantidade,
                'preco_unitario': preco_unitario,
                'desconto_percentual': desconto_percentual,
                'valor_desconto': round(valor_desconto, 2),
                'valor_bruto': round(valor_bruto, 2),
                'valor_liquido': round(valor_liquido, 2),
                'custo_total': round(custo_total, 2),
                'lucro': round(lucro, 2),
                'margem_percentual': round(margem_percentual, 2),
                'canal_venda': random.choice(['Online', 'Loja Física', 'Telefone', 'Email'])
            }
            vendas_data.append(venda)
        
        transformed_data['vendas'] = pd.DataFrame(vendas_data)
        
        logging.info("Transformação de dados concluída")
        return transformed_data
    
    def load_data(self, transformed_data: Dict[str, pd.DataFrame]):
        """
        Carrega os dados transformados no Data Warehouse
        """
        logging.info("Iniciando carregamento de dados...")
        
        try:
            # Carrega dimensões primeiro
            transformed_data['clientes'].to_sql('dim_clientes', self.conn, if_exists='replace', index=False)
            transformed_data['produtos'].to_sql('dim_produtos', self.conn, if_exists='replace', index=False)
            transformed_data['vendedores'].to_sql('dim_vendedores', self.conn, if_exists='replace', index=False)
            transformed_data['tempo'].to_sql('dim_tempo', self.conn, if_exists='replace', index=False)
            
            # Carrega fato por último
            transformed_data['vendas'].to_sql('fato_vendas', self.conn, if_exists='replace', index=False)
            
            self.conn.commit()
            logging.info("Carregamento de dados concluído com sucesso")
            
        except Exception as e:
            logging.error(f"Erro no carregamento de dados: {e}")
            self.conn.rollback()
    
    def run_etl_process(self):
        """
        Executa o processo completo de ETL
        """
        logging.info("=== INICIANDO PROCESSO ETL ===")
        
        # Extract
        raw_data = self.extract_data()
        
        # Transform
        transformed_data = self.transform_data(raw_data)
        
        # Load
        self.load_data(transformed_data)
        
        logging.info("=== PROCESSO ETL CONCLUÍDO ===")
    
    def generate_reports(self):
        """
        Gera relatórios analíticos do Data Warehouse
        """
        logging.info("Gerando relatórios analíticos...")
        
        reports = {}
        
        # Relatório 1: Vendas por Região
        query1 = """
        SELECT 
            c.regiao,
            COUNT(v.venda_id) as total_vendas,
            SUM(v.valor_liquido) as receita_total,
            AVG(v.valor_liquido) as ticket_medio,
            SUM(v.lucro) as lucro_total
        FROM fato_vendas v
        JOIN dim_clientes c ON v.cliente_id = c.cliente_id
        GROUP BY c.regiao
        ORDER BY receita_total DESC
        """
        
        reports['vendas_por_regiao'] = pd.read_sql_query(query1, self.conn)
        
        # Relatório 2: Top 10 Produtos mais vendidos
        query2 = """
        SELECT 
            p.nome_produto,
            p.categoria,
            SUM(v.quantidade) as qtd_vendida,
            SUM(v.valor_liquido) as receita_produto,
            AVG(v.margem_percentual) as margem_media
        FROM fato_vendas v
        JOIN dim_produtos p ON v.produto_id = p.produto_id
        GROUP BY p.produto_id, p.nome_produto, p.categoria
        ORDER BY receita_produto DESC
        LIMIT 10
        """
        
        reports['top_produtos'] = pd.read_sql_query(query2, self.conn)
        
        # Relatório 3: Performance de Vendedores
        query3 = """
        SELECT 
            vend.nome,
            vend.regiao,
            COUNT(v.venda_id) as total_vendas,
            SUM(v.valor_liquido) as receita_vendedor,
            AVG(v.valor_liquido) as ticket_medio,
            vend.meta_mensal,
            CASE 
                WHEN SUM(v.valor_liquido) >= vend.meta_mensal THEN 'Meta Atingida'
                ELSE 'Meta Não Atingida'
            END as status_meta
        FROM fato_vendas v
        JOIN dim_vendedores vend ON v.vendedor_id = vend.vendedor_id
        GROUP BY vend.vendedor_id, vend.nome, vend.regiao, vend.meta_mensal
        ORDER BY receita_vendedor DESC
        """
        
        reports['performance_vendedores'] = pd.read_sql_query(query3, self.conn)
        
        # Relatório 4: Evolução mensal das vendas
        query4 = """
        SELECT 
            t.ano,
            t.mes,
            t.nome_mes,
            COUNT(v.venda_id) as total_vendas,
            SUM(v.valor_liquido) as receita_mensal,
            SUM(v.lucro) as lucro_mensal,
            AVG(v.margem_percentual) as margem_media
        FROM fato_vendas v
        JOIN dim_tempo t ON v.data_id = t.data_id
        GROUP BY t.ano, t.mes, t.nome_mes
        ORDER BY t.ano, t.mes
        """
        
        reports['evolucao_mensal'] = pd.read_sql_query(query4, self.conn)
        
        # Salva relatórios em CSV
        for nome_relatorio, df in reports.items():
            df.to_csv(f'{nome_relatorio}.csv', index=False)
            logging.info(f"Relatório {nome_relatorio} salvo em CSV")
        
        return reports
    
    def data_quality_check(self):
        """
        Executa verificações de qualidade dos dados
        """
        logging.info("Executando verificações de qualidade de dados...")
        
        quality_results = {}
        
        # Verifica registros duplicados
        duplicates_query = """
        SELECT 
            'fato_vendas' as tabela,
            COUNT(*) as total_registros,
            COUNT(DISTINCT venda_id) as registros_unicos,
            COUNT(*) - COUNT(DISTINCT venda_id) as duplicatas
        FROM fato_vendas
        """
        
        quality_results['duplicatas'] = pd.read_sql_query(duplicates_query, self.conn)
        
        # Verifica valores nulos críticos
        nulls_query = """
        SELECT 
            'Vendas com cliente_id nulo' as verificacao,
            COUNT(*) as registros_problema
        FROM fato_vendas 
        WHERE cliente_id IS NULL
        
        UNION ALL
        
        SELECT 
            'Vendas com produto_id nulo' as verificacao,
            COUNT(*) as registros_problema
        FROM fato_vendas 
        WHERE produto_id IS NULL
        
        UNION ALL
        
        SELECT 
            'Vendas com valor negativo' as verificacao,
            COUNT(*) as registros_problema
        FROM fato_vendas 
        WHERE valor_liquido < 0
        """
        
        quality_results['valores_nulos'] = pd.read_sql_query(nulls_query, self.conn)
        
        # Verifica integridade referencial
        integrity_query = """
        SELECT 
            'Vendas sem cliente correspondente' as verificacao,
            COUNT(*) as registros_problema
        FROM fato_vendas v
        LEFT JOIN dim_clientes c ON v.cliente_id = c.cliente_id
        WHERE c.cliente_id IS NULL
        """
        
        quality_results['integridade'] = pd.read_sql_query(integrity_query, self.conn)
        
        logging.info("Verificações de qualidade concluídas")
        return quality_results

    def close_connection(self):
        """Fecha a conexão com o banco de dados"""
        if self.conn:
            self.conn.close()
            logging.info("Conexão com banco de dados fechada")

# Função principal para executar o ETL
def main():
    """
    Função principal que executa todo o pipeline de ETL
    """
    print("=== SISTEMA ETL E DATA WAREHOUSE ===")
    print("Autor: Gabriel Borges")
    print("=====================================\n")
    
    # Inicializa o sistema ETL
    etl_system = DataWarehouseETL()
    
    try:
        # Executa o processo ETL
        etl_system.run_etl_process()
        
        # Gera relatórios
        print("\n=== GERANDO RELATÓRIOS ===")
        reports = etl_system.generate_reports()
        
        # Mostra alguns resultados
        print("\n=== RESUMO DOS RESULTADOS ===")
        for nome, df in reports.items():
            print(f"\n{nome.upper()}:")
            print(df.head())
        
        # Executa verificações de qualidade
        print("\n=== VERIFICAÇÕES DE QUALIDADE ===")
        quality_results = etl_system.data_quality_check()
        
        for nome, df in quality_results.items():
            print(f"\n{nome.upper()}:")
            print(df)
        
        print("\n=== PROCESSO CONCLUÍDO COM SUCESSO ===")
        
    except Exception as e:
        logging.error(f"Erro durante execução: {e}")
        
    finally:
        etl_system.close_connection()

if __name__ == "__main__":
    main()