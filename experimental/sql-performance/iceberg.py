"""Small owned Iceberg environment; no Cargo build and no shared service mutation."""
import importlib.util
import json
from pathlib import Path
import subprocess
import time
from common import ROOT
from services import command

spec=importlib.util.spec_from_file_location('iceberg_fixture',ROOT/'rsigma-antalya-runner/scripts/iceberg_fixture.py')
fixture=importlib.util.module_from_spec(spec);spec.loader.exec_module(fixture)


class Iceberg:
    def __init__(self,services,client,output):
        self.services=services;self.client=client;self.output=Path(output);self.names=[];self.volumes=[]
        self.s3=services.prefix+'-s3';self.catalog=services.prefix+'-catalog';self.loader=services.prefix+'-loader'

    def address(self,name):
        info=json.loads(command(['docker','inspect',name]))[0]
        return info['NetworkSettings']['Networks'][self.services.prefix]['IPAddress']

    def observe(self,path):
        response=self.services.session.get('http://'+self.address(self.catalog)+':5000/v1/'+path,
            headers={'Authorization':'Bearer rsigma-fixture-token'},timeout=5)
        response.raise_for_status();return response.json()

    def __enter__(self):
        config='s3:\n  endpoint: http://rustfs:9000\n  pathStyleAccess: true\n  accessKeyID: rsigmaprobe\n  secretAccessKey: rsigmaprobe-secret\n  region: us-east-1\n'
        (self.output/'catalog.yaml').write_text('uri: jdbc:sqlite:file:/tmp/catalog.sqlite?journal_mode=WAL&synchronous=OFF\nwarehouse: s3://warehouse\n'+config+'bearerTokens:\n  - value: rsigma-fixture-token\n')
        (self.output/'cli.yaml').write_text('uri: http://ice-rest-catalog:5000\nbearerToken: rsigma-fixture-token\n'+config)
        try:
            self.names.append(self.s3)
            command(['docker','run','-d','--rm','--name',self.s3,'--network',self.services.prefix,'--network-alias','rustfs',
                     '--memory','512m','--memory-swap','512m','--cpus','1','-e','RUSTFS_ACCESS_KEY=rsigmaprobe',
                     '-e','RUSTFS_SECRET_KEY=rsigmaprobe-secret','-e','RUSTFS_CONSOLE_ENABLE=false',fixture.S3_IMAGE])
            info=json.loads(command(['docker','inspect',self.s3]))[0]
            self.volumes=[m['Name'] for m in info['Mounts'] if m['Type']=='volume']
            (self.output/'owned-volumes.json').write_text(json.dumps(self.volumes)+'\n')
            for _ in range(60):
                ready=subprocess.run(['curl','-fsS','--max-time','2','--noproxy','*','--aws-sigv4','aws:amz:us-east-1:s3',
                    '--user','rsigmaprobe:rsigmaprobe-secret','-X','PUT','http://'+self.address(self.s3)+':9000/warehouse'],capture_output=True,timeout=4)
                if ready.returncode==0:break
                time.sleep(.5)
            else:raise RuntimeError('RustFS readiness timeout')
            self.names.append(self.catalog)
            command(['docker','run','-d','--rm','--name',self.catalog,'--network',self.services.prefix,'--network-alias','ice-rest-catalog',
                '--memory','384m','--memory-swap','384m','--cpus','1','-e','JAVA_TOOL_OPTIONS=-Xmx160m -XX:ActiveProcessorCount=2',
                '-v',str((self.output/'catalog.yaml').resolve())+':/etc/ice/ice-rest-catalog.yaml:ro',fixture.CATALOG_IMAGE])
            for _ in range(120):
                try:self.observe('config');break
                except (OSError,ValueError):time.sleep(.5)
            else:raise RuntimeError('Iceberg catalog readiness timeout')
            self.client.raw("CREATE DATABASE exp_ice ENGINE=DataLakeCatalog('http://ice-rest-catalog:5000') SETTINGS catalog_type='rest',auth_header='Authorization: Bearer rsigma-fixture-token',storage_endpoint='http://rustfs:9000',warehouse='s3://warehouse',aws_access_key_id='rsigmaprobe',aws_secret_access_key='rsigmaprobe-secret'")
            return self
        except BaseException:
            self.__exit__();raise

    def import_files(self,paths,table,partition=None):
        if partition not in (None, "day", "hour"):
            raise ValueError("Unsupported fixture partition transform")
        self.names.append(self.loader)
        try:
            return command(['docker','run','--rm','--name',self.loader,'--network',self.services.prefix,
                '--memory','384m','--memory-swap','384m','--cpus','1','-e','JAVA_TOOL_OPTIONS=-Xmx192m -XX:ActiveProcessorCount=2',
                '-e','AWS_REGION=us-east-1','-e','AWS_ACCESS_KEY_ID=rsigmaprobe','-e','AWS_SECRET_ACCESS_KEY=rsigmaprobe-secret',
                '-e','AWS_ENDPOINT_URL_S3=http://'+self.address(self.s3)+':9000',
                '-v',str((self.output/'cli.yaml').resolve())+':/etc/ice/cli.yaml:ro',fixture.ICE_IMAGE,
                '--config','/etc/ice/cli.yaml','insert','logs.'+table,'-p',
                *(['--partition',json.dumps([{'column':'ts','transform':partition}])] if partition else ['--force-no-copy']),*paths])
        finally:
            # --rm normally removes it; retain ownership if a timed-out process left it behind.
            state=subprocess.run(['docker','inspect',self.loader],capture_output=True,timeout=10)
            if state.returncode:self.names.remove(self.loader)

    def __exit__(self,*exc):
        records=[]
        for name in reversed(self.names):
            try:
                result=subprocess.run(['docker','rm','-f','-v',name],capture_output=True,text=True,timeout=30)
                records.append({'name':name,'exit':result.returncode,'stderr':result.stderr})
            except (OSError,subprocess.SubprocessError) as error:
                records.append({'name':name,'exit':1,'error_type':type(error).__name__,'error':str(error)})
        for volume in self.volumes:
            try:
                state=subprocess.run(['docker','volume','inspect',volume],capture_output=True,text=True,timeout=10)
                absent=state.returncode!=0 and 'no such volume' in state.stderr.lower()
                records.append({'volume':volume,'exit':0 if absent else 1,'verified_absent':absent,'stderr':state.stderr})
            except (OSError,subprocess.SubprocessError) as error:
                records.append({'volume':volume,'exit':1,'error':str(error)})
        (self.output/'iceberg-cleanup.json').write_text(json.dumps(records,indent=2)+'\n')
        if any(r['exit'] for r in records):raise RuntimeError('Iceberg cleanup failed; see iceberg-cleanup.json')
        self.names.clear()
