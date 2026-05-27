from datetime import timedelta  
from airflow.utils.dates import days_ago
from airflow import DAG, utils
from airflow.operators.python import ExternalPythonOperator, PythonOperator
from airflow.models import Variable
from os import environ

dag_name = "dbt_data_pipeline"
correlation_id = "{{ run_id }}"
dbt_project_name = "demo_project"
dbt_profiles = Variable.get('dbt_profiles', default_var='')
python_binary = '/usr/local/airflow/python3-virtualenv/dbt-env/bin/python'
environ["DBT_PROFILES"] = dbt_profiles



# DAG에 대한 입력으로 사용되는 기본 인수 정의
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'retries': 0,
    'retry_delay': timedelta(minutes=2),
    'provide_context': True,
    'email': ['airflow@example.com'],
    'email_on_failure': False,
    'email_on_retry': False
}

# DAG 객체 초기화
dag = DAG(  
    dag_name,
    default_args=default_args,
    dagrun_timeout=timedelta(hours=2),
    schedule_interval='0 3 * * *',
    catchup=True,
)

def dbt_run(project_name, model_name):
    import os
    import shutil
    import tempfile
    from dbt.cli.main import dbtRunner, dbtRunnerResult
     
    try:   
        print(f"PRINTINFO: Starting dbt_run method for model {model_name}")
        
        temp_dir = tempfile.mkdtemp(dir="/tmp")
        project_temp_path = f"{temp_dir}/{project_name}"
        
        # DBT 프로젝트를 /tmp 디렉토리로 복사
        shutil.copytree(
            f"/usr/local/airflow/dags/{project_name}", 
            project_temp_path, 
            dirs_exist_ok=True
        )
        
        # 프로필 디렉토리 설정
        profiles_dir = f"{temp_dir}/profiles"
        os.makedirs(profiles_dir, exist_ok=True)
    
        # profiles.yml 작성
        with open(f'{profiles_dir}/profiles.yml', 'w') as profiles_yml:
            profiles_yml.write(os.getenv('DBT_PROFILES'))
    
        dbt = dbtRunner()
        
        # CLI 인수를 문자열 리스트로 생성
        cli_args = [
            "run", 
            "--project-dir", project_temp_path, 
            "--select", f"{model_name}", 
            "--profiles-dir", profiles_dir,
            "--no-version-check"  # 빠른 실행을 위해 버전 확인 건너뛰기
        ]
        
        print(f"PRINTINFO: Running dbt with args: {cli_args}")
        
        # 명령 실행
        res: dbtRunnerResult = dbt.invoke(cli_args)
        
        if res.success:
            print(f"PRINTINFO: dbt run successful for model: {model_name}")
            return str(res.result)
        else:
            error_msg = f'dbt run failed for model {model_name}: {res.result}'
            if res.exception:
                error_msg += f' Exception: {res.exception}'
            print(f"PRINTERROR: {error_msg}")
            raise Exception(error_msg)
    except Exception as e:
        print(f"PRINTERROR: Error in dbt_run for model {model_name}: {str(e)}")
        raise
    finally:
        # 임시 디렉토리 정리
        if 'temp_dir' in locals():
            shutil.rmtree(temp_dir, ignore_errors=True)
    

def load_manifest(project_name):
    from json import load
    """로컬 디렉토리에서 dbt 매니페스트 파일 반환"""
    with open(f"/usr/local/airflow/dags/{project_name}/target/manifest.json") as manifest_json:
        contents = load(manifest_json)
    return contents


def make_dbt_task(job_name, model_name, project_name, dag):
    """개별 모델을 실행하는 Airflow 연산자 반환"""
    dbt_run_task = ExternalPythonOperator(
            task_id=job_name,
            python=python_binary,
            python_callable=dbt_run,
            op_kwargs={'project_name': project_name, 'model_name': model_name} ,
            dag=dag
        )

    return dbt_run_task


# 생성할 모든 모델에 대해 매니페스트 파일을 파싱하는 함수 정의
def create_operators(dbt_project_name, dag, dbt_manifest, tag):

    dbt_tasks = {}
    for node_key, node_dict in dbt_manifest["nodes"].items():
        if node_dict["resource_type"] == "model" and node_dict["fqn"][1] != "example" and tag in node_dict["config"]["tags"]:
            job_name = node_dict["name"]
            model_name = node_dict["fqn"][1] + "." + node_dict["fqn"][2]
            dbt_tasks[node_key] = make_dbt_task(job_name=job_name, model_name=model_name, dag=dag, project_name=dbt_project_name)
    
    return dbt_tasks
        
        
def create_dependecies(dbt_tasks, dbt_manifest, tag):
    
    for node_key, node_dict in dbt_manifest["nodes"].items():
        if node_dict["resource_type"] == "model" and node_dict["fqn"][1] != "example" and tag in node_dict["config"]["tags"]:
    
            # 모든 모델 -> 모델 의존성 설정
            for upstream_node_key in dbt_manifest["nodes"][node_key]["depends_on"]["nodes"]:
                
                # nodes 딕셔너리에 나타나지 않을 소스와 매크로에 대비
                upstream_node_type = dbt_manifest["nodes"].get(upstream_node_key, {}).get("resource_type", "other")
                if upstream_node_type == "model":
                    dbt_tasks[upstream_node_key] >> dbt_tasks[node_key]


dbt_manifest = load_manifest(project_name=dbt_project_name)

dag_list = []

# 별도의 DAG를 정의하는 데 사용할 태그 목록 가져오기
for node_key, node_dict in dbt_manifest["nodes"].items():
    if node_dict["resource_type"] == "model" and node_dict["fqn"][1] != "example":
        dag_list.extend(x for x in node_dict["config"]["tags"] if x not in dag_list)


# 모든 의존성이 동일한 태그를 가지고 있다고 가정
for tag in dag_list:
    dag_id = f"{tag}_{dag_name}"
    
    dag = DAG(  
        dag_id,
        default_args=default_args,
        dagrun_timeout=timedelta(hours=2),
        schedule_interval='0 3 * * *',
        catchup=True,
    )
    
    dbt_tasks = create_operators(dbt_project_name, dag, dbt_manifest, tag)
    
    create_dependecies(dbt_tasks, dbt_manifest, tag)
    
    globals()[dag_id] = dag