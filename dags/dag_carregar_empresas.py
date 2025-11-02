import pandas as pd
import requests
from airflow.sdk.dag import dag
from airflow.sdk.task import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pendulum

# --- Constantes globais ---
COMPANIES_URL = 'https://arquivos.receitafederal.gov.br/dados/cnpj/dados_abertos_cnpj/2025-10/Empresas0.zip'
# O Airflow dá um caminho para arquivos temporarios /tmp
FILE_PATH= "/tmp/empresas.zip"



# -- Definição da DAG ---
@dag(
  dag_id="pipeline_empresas_cnpj", # Nome que vai aparecer na UI do Airflow
  schedule=None, # Só vai rodar manual, sem agendamento
  start_date=pendulum.datetime(2025,11,1, tz="America/Sao_Paulo"), #data de inicio
  catchup=False, #Não rodar "execuções antigas"
  tags=["cnpj","etl"]
)
def etl_pipeline_empresas():  
  """
  DAG para baixar dados de empresas (CNPJ) e dcarregar no postgres.
  Demonsta a separação de tarefas (Extract/Load)
  """
  
  @task
  def extract(url: str, file_path: str) -> str:
    """
    Task 1: Baixa o arquivo zipado da URL e salva localmente.
    Retorna o caminho do arquivo (filepath) para pŕoxima task.
    Args:
        url (str): Url do Arquivo
        file_path (str): Caminho do arquivo salvo

    Returns:
        str: Caminho do arquivo salvo.
    """
    print(f"Baixando o arquivo de: {url}")
    try:
      response = requests.get(url)
      # Verifica se o download deu certo
      response.raise_for_status() 
      
      with open(file_path, 'wb') as f:
        f.write(response.content)
      
      print(f"Arquivo salvo em: {file_path}")
      return file_path
    except Exception as e:
      print(f"❌ Erro no download: {e}")
      raise # Força a task a falhar para o Airflow saber
      
  @task
  def load(file_path: str):
    """
    Task 2: Recebe o caminho do arquivo, lê em chunks e carrega no Postgres

    Args:
        file_path (str): Caminho do arquivo
    """
    print(f"Iniciando carregamento do arquivo: {file_path}")
    
    # Instanciando o Hook do Airflow
    print("Ciando conexão do banco de dados do projeto com o Airflow Hook...")
    pg_hook = PostgresHook(postgres_conn_id="postgres_cnpj_db")
    
    engine = pg_hook.get_sqlalchemy_engine()
    if engine is None:
      raise Exception("Não foi possível conetar ao banco de dados do Projeto 1")

    company_columns = [ 'cnpj_basico', 'razao_social', 'natureza_juridica', 'qualificacao_responsavel', 'capital_social', 'porte_empresa', 'ente_federativo_responsavel' ]
          
    print("Iniciando leitura dos chunks...")
    chunk_count = 0
    try:
      company_iterator = pd.read_csv(
                      file_path,
                      sep=';', header=None, names=company_columns,
                      encoding='latin-1', compression='zip',
                      chunksize=100000
                  )
                  
      for chunk in company_iterator:
        if chunk_count == 0:
          sql_action = 'replace'
        else:
          sql_action = 'append'
        
        chunk.to_sql('empresas', engine, if_exists=sql_action, index=False)
        chunk_count += 1
        print(f"🚀 Pedaço {chunk_count} carregado com sucesso.")
        
      print("✅ Carga finalizada com sucesso!")

    except Exception as e:
      print(f"❌ Erro durante a carga dos chunks: {e}")
      raise    
    
  #--- DEFINIÇÃO DO PIPELINE (ORQUESTRAÇÃO) ---
  extracted_file_path = extract(url=COMPANIES_URL, file_path=FILE_PATH)
  load(extracted_file_path)
  
# Esta linha final "instancia" a DAG no Airflow
etl_pipeline_empresas()