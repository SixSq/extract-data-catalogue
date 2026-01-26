"""
Data Catalogue Pipeline Module

Handles data ingestion from telescope to S3 and orchestrates 
multi-step processing pipelines with full traceability.
"""

import os
from pathlib import Path
from typing import Dict, List, Callable, Optional, Any
from datetime import datetime
import requests
from nuvla.api import Api as Nuvla
from .producer import DataProducer


class DataPipeline:
    """
    Manages data ingestion and processing pipelines with traceability.
    """
    
    def __init__(self, 
                 nuvla_endpoint: str,
                 nuvla_key: str,
                 nuvla_secret: str,
                 s3_bucket: str,
                 s3_credential: str,
                 infra_service_id: str):
        """
        Initialize the data pipeline.
        
        Args:
            nuvla_endpoint: Nuvla API endpoint
            nuvla_key: Nuvla API key
            nuvla_secret: Nuvla API secret
            s3_bucket: S3 bucket name for data storage
            s3_credential: Nuvla S3 credential ID
            infra_service_id: Nuvla infrastructure service ID
        """
        # Initialize Nuvla client
        self.nuvla = Nuvla(endpoint=nuvla_endpoint, insecure=False)
        resp = self.nuvla.login_apikey(nuvla_key, nuvla_secret)
        if not resp or resp.status_code != 201:
            raise RuntimeError("Failed to login to Nuvla. Please check your credentials.")
        
        # Initialize producer
        self.producer = DataProducer(
            nuvla=self.nuvla,
            bucket=s3_bucket,
            s3_credential=s3_credential,
            infra_service_id=infra_service_id
        )
        
        self.s3_bucket = s3_bucket
        self.s3_credential = s3_credential
        self.infra_service_id = infra_service_id
    
    def ingest_data(self, 
                    local_data_paths: List[str],
                    obs_id: str,
                    extra_metadata: Optional[Dict[str, Any]] = None,
                    create_raw_dataset: bool = False) -> Dict[str, Any]:
        """
        Ingest new telescope data: upload to S3 and create data records.
        Creates one data record per file, and optionally one dataset for all files.
        
        Args:
            local_data_paths: List of paths to local data files from telescope
            obs_id: Observation ID
            extra_metadata: Additional metadata to attach to all records
            create_raw_dataset: Whether to create a dataset for raw data (filtered by ObsID)
            
        Returns:
            Dictionary containing:
                - s3_uris: List of S3 URIs of uploaded data
                - record_ids: List of created data record IDs
                - dataset_id: Dataset ID if created, None otherwise
        """
        
        s3_uris = []
        record_ids = []
        timestamp = datetime.utcnow().strftime('%Y%m%d_%H%M%S')
        
        print(f"Ingesting {len(local_data_paths)} file(s) for observation {obs_id}")
        
        # Process each file
        for idx, local_data_path in enumerate(local_data_paths, 1):
            print(f"\n[{idx}/{len(local_data_paths)}] Processing {Path(local_data_path).name}")
            
            # Prepare S3 path
            file_name = Path(local_data_path).name
            s3_key = f"raw/{obs_id}/{timestamp}/{file_name}"
            
            # Read file content
            with open(local_data_path, 'rb') as f:
                content = f.read()
            
            # Prepare metadata for this file
            metadata = {
                'ObsID': obs_id,
                'status': 'raw',
                'ingestion_time': timestamp,
                'file_size': os.path.getsize(local_data_path),
                'file_index': idx,
                'batch_size': len(local_data_paths)
            }
            
            if extra_metadata:
                # Remove 'extract:' prefix if present, producer will add it
                clean_metadata = {}
                for key, value in extra_metadata.items():
                    clean_key = key.replace('extract:', '')
                    clean_metadata[clean_key] = value
                metadata.update(clean_metadata)
            
            # Upload to S3 and create data record via Nuvla
            print(f"  Uploading to s3://{self.s3_bucket}/{s3_key}")
            self.producer.produce(
                content=content,
                object_path=s3_key,
                name=f"Raw observation {obs_id} - {file_name}",
                description=f"Raw telescope data for observation {obs_id} (file {idx}/{len(local_data_paths)})",
                content_type="application/octet-stream",
                tags=['raw', 'telescope', obs_id],
                extra_attributes=metadata
            )
            
            s3_uri = f"s3://{self.s3_bucket}/{s3_key}"
            s3_uris.append(s3_uri)
            
            print(f"  Uploaded successfully")
        
        # Get all created record IDs
        print(f"\nRetrieving created data records...")
        records_resp = self.nuvla.search('data-record', 
                                         filter=f'extract:ObsID="{obs_id}" and extract:status="raw" and extract:ingestion_time="{timestamp}"',
                                         orderby='created:asc')
        records = records_resp.data.get('resources', [])
        record_ids = [record['id'] for record in records]
        
        print(f"Created {len(record_ids)} data record(s) for {obs_id}")
        
        # Optionally create a single dataset for all raw files filtered by ObsID
        dataset_id = None
        if create_raw_dataset:
            dataset_name = f"Raw Data - {obs_id}"
            dataset_description = f"All raw telescope data for observation {obs_id} ({len(local_data_paths)} files)"
            dataset_filter = f'extract:ObsID="{obs_id}" and extract:status="raw"'
            dataset_id = self.create_dataset(
                name=dataset_name,
                description=dataset_description,
                filter_expr=dataset_filter,
                extra_metadata={
                    'ObsID': obs_id,
                    'file_count': len(local_data_paths)
                }
            )
        
        return {
            's3_uris': s3_uris,
            'record_ids': record_ids,
            'dataset_id': dataset_id
        }
    
    def query_data_catalog(self, filter_expr: str) -> List[Dict[str, Any]]:
        """
        Query data catalog for records matching filter criteria.
        
        Args:
            filter_expr: Filter expression (e.g., 'extract:ObsID==20260123-SUNOBS and extract:status==raw')
            
        Returns:
            List of matching data records with metadata
        """
        # Convert == to = for Nuvla query format
        nuvla_filter = filter_expr.replace('==', '=')
        # Wrap values in quotes for Nuvla
        import re
        nuvla_filter = re.sub(r'=([^"\s]+)', r'="\1"', nuvla_filter)
        
        print(f"Querying with filter: {nuvla_filter}")
        response = self.nuvla.search('data-record', filter=nuvla_filter)
        records = response.data.get('resources', [])
        
        results = []
        for record in records:
            # Get data object to retrieve S3 info
            data_object_id = record.get('data-object')
            s3_path = None
            if data_object_id:
                try:
                    data_object = self.nuvla.get(data_object_id)
                    bucket = data_object.data.get('bucket')
                    key = data_object.data.get('object')
                    s3_path = f"s3://{bucket}/{key}"
                except Exception as e:
                    print(f"Warning: Could not get data object {data_object_id}: {e}")
            
            results.append({
                'id': record.get('id'),
                's3_path': s3_path,
                'data_object_id': data_object_id,
                'metadata': record
            })
        
        return results
    
    def feed_data_catalog_with_new_record(self,
                                         data_path: str,
                                         extra_attributes: Dict[str, Any]) -> str:
        """
        Upload processed data to S3 and create a new catalog record.
        
        Args:
            data_path: Local path to processed data file
            extra_attributes: Metadata attributes for the new record
            
        Returns:
            Record ID of the created catalog entry
        """
        # Extract key metadata (handle both with and without 'extract:' prefix)
        obs_id = extra_attributes.get('extract:ObsID') or extra_attributes.get('ObsID', 'unknown')
        status = extra_attributes.get('extract:status') or extra_attributes.get('status', 'processed')
        run_id = extra_attributes.get('extract:RunID') or extra_attributes.get('RunID', 'default')
        
        # Prepare S3 path for processed data
        timestamp = datetime.utcnow().strftime('%Y%m%d_%H%M%S')
        file_name = Path(data_path).name
        s3_key = f"processed/{obs_id}/{status}/{run_id}/{timestamp}/{file_name}"
        
        # Read file content
        with open(data_path, 'rb') as f:
            content = f.read()
        
        # Prepare metadata (remove 'extract:' prefix, producer will add it)
        metadata = {}
        for key, value in extra_attributes.items():
            clean_key = key.replace('extract:', '')
            metadata[clean_key] = value
        
        metadata['processing_time'] = timestamp
        metadata['file_size'] = os.path.getsize(data_path)
        
        # Upload to S3 and create data record via Nuvla
        print(f"Uploading processed data to s3://{self.s3_bucket}/{s3_key}")
        self.producer.produce(
            content=content,
            object_path=s3_key,
            name=f"{status} - {obs_id}",
            description=f"Processed data: {status} for observation {obs_id}, run {run_id}",
            content_type="application/octet-stream",
            tags=['processed', obs_id, run_id, status],
            extra_attributes=metadata
        )
        
        # Get the created record ID
        records_resp = self.nuvla.search('data-record',
                                         filter=f'extract:ObsID="{obs_id}" and extract:status="{status}" and extract:RunID="{run_id}"',
                                         orderby='created:desc',
                                         last=1)
        records = records_resp.data.get('resources', [])
        record_id = records[0]['id'] if records else None
        
        print(f"Created catalog record {record_id} for {status}")
        return record_id
    
    def create_dataset(self,
                      name: str,
                      description: str,
                      filter_expr: str,
                      extra_metadata: Optional[Dict[str, Any]] = None) -> str:
        """
        Create a new dataset to group related data records using a filter.
        
        Args:
            name: Dataset name
            description: Dataset description
            filter_expr: Filter expression to automatically include matching data records
                        (e.g., 'extract:ObsID="20260123-SUNOBS" and extract:RunID="123"')
            extra_metadata: Additional metadata for the dataset
            
        Returns:
            Dataset ID
        """
        dataset_data = {
            'name': name,
            'description': description,
            'module-filter': 'data-record',
            'data-record-filter': filter_expr
        }
        
        if extra_metadata:
            for key, value in extra_metadata.items():
                if not key.startswith('extract:'):
                    key = f'extract:{key}'
                dataset_data[key] = value
        
        # Create dataset using Nuvla API
        dataset = self.nuvla.add('data-set', dataset_data)
        dataset_id = dataset.data['resource-id']
        
        print(f"Created dataset {dataset_id}: {name}")
        print(f"  Filter: {filter_expr}")
        return dataset_id
    
    def run_pipeline(self,
                     obs_id: str,
                     run_id: str,
                     processing_steps: List[Callable],
                     step_names: Optional[List[str]] = None,
                     create_run_dataset: bool = True) -> Dict[str, Any]:
        """
        Run a multi-step processing pipeline with full traceability.
        
        Args:
            obs_id: Observation ID to process
            run_id: Unique run identifier for this pipeline execution
            processing_steps: List of processing functions. Each function takes a list of input paths
                            and returns a list of output paths: func(input_paths: List[str]) -> List[str]
            step_names: Optional names for each step (defaults to step1, step2, etc.)
            create_run_dataset: Whether to create a dataset for this run (default: True)
            
        Returns:
            Dictionary containing:
                - record_ids: List of all record IDs created across all steps
                - dataset_id: Dataset ID if created, None otherwise
        """
        if step_names is None:
            step_names = [f"step{i+1}" for i in range(len(processing_steps))]
        
        if len(processing_steps) != len(step_names):
            raise ValueError("Number of processing steps must match number of step names")
        
        # Create dataset for this pipeline run with filter
        dataset_id = None
        if create_run_dataset:
            dataset_name = f"Pipeline Run {run_id} - {obs_id}"
            dataset_description = f"Data processing pipeline for observation {obs_id}, run {run_id}"
            # Create filter to automatically include all records from this run
            dataset_filter = f'extract:ObsID="{obs_id}" and extract:RunID="{run_id}"'
            dataset_id = self.create_dataset(
                name=dataset_name,
                description=dataset_description,
                filter_expr=dataset_filter,
                extra_metadata={
                    'pipeline_steps': len(processing_steps),
                    'step_names': ','.join(step_names)
                }
            )
        
        record_ids = []
        # Start with 'raw' status - first step will read raw ingested data
        current_status = 'raw'
        
        for i, (step_func, step_name) in enumerate(zip(processing_steps, step_names)):
            print(f"\n{'='*60}")
            print(f"Running {step_name} (step {i+1}/{len(processing_steps)})")
            print(f"{'='*60}")
            
            # Query for ALL input data from previous step
            # First step (i=0): reads raw data from ingest_data (no RunID filter)
            # Subsequent steps: reads outputs from previous step (with RunID filter)
            filter_expr = f"extract:ObsID=={obs_id} and extract:status=={current_status}"
            if i > 0:  # After first step, also filter by RunID to get this run's data
                filter_expr += f" and extract:RunID=={run_id}"
            
            print(f"Querying catalog: {filter_expr}")
            input_records = self.query_data_catalog(filter_expr)
            
            if not input_records:
                raise ValueError(f"No input data found for {step_name} with filter: {filter_expr}")
            
            print(f"Found {len(input_records)} input file(s)")
            
            # Download ALL files from S3 to local temp files
            local_inputs = []
            for idx, input_record in enumerate(input_records, 1):
                input_data_path = input_record['s3_path']
                data_object_id = input_record['data_object_id']
                print(f"  [{idx}/{len(input_records)}] Downloading {Path(input_data_path).name}...")
                local_input = self._download_from_s3(input_data_path, data_object_id)
                local_inputs.append(local_input)
            
            # Run processing step with ALL input files
            print(f"Executing {step_name} on {len(local_inputs)} file(s)...")
            output_data_paths = step_func(local_inputs)
            
            # Ensure output is a list
            if isinstance(output_data_paths, str):
                output_data_paths = [output_data_paths]
            
            print(f"Step produced {len(output_data_paths)} output file(s)")
            
            # Upload ALL output files and create records
            step_status = f"{step_name}_done"
            step_record_ids = []
            
            for file_idx, output_data_path in enumerate(output_data_paths, 1):
                print(f"  [{file_idx}/{len(output_data_paths)}] Uploading {Path(output_data_path).name}...")
                
                extra_attributes = {
                    'ObsID': obs_id,
                    'status': step_status,
                    'RunID': run_id,
                    'step_number': i + 1,
                    'step_name': step_name,
                    'file_index': file_idx,
                    'output_count': len(output_data_paths)
                }
                
                record_id = self.feed_data_catalog_with_new_record(
                    output_data_path,
                    extra_attributes
                )
                
                step_record_ids.append(record_id)
            
            record_ids.extend(step_record_ids)
            current_status = step_status
            
            # Cleanup temp files
            for local_input in local_inputs:
                os.remove(local_input)
            
            print(f"{step_name} completed: created {len(step_record_ids)} record(s)")
        
        print(f"\n{'='*60}")
        print(f"Pipeline completed successfully!")
        print(f"Created {len(record_ids)} total record(s) across all steps")
        if dataset_id:
            print(f"Dataset ID: {dataset_id}")
        print(f"{'='*60}\n")
        
        return {
            'record_ids': record_ids,
            'dataset_id': dataset_id
        }
    
    def _download_from_s3(self, s3_uri: str, data_object_id: str = None) -> str:
        """
        Download file from S3 to local temp directory using Nuvla API.
        
        Args:
            s3_uri: S3 URI (s3://bucket/key)
            data_object_id: Optional data object ID to download from
            
        Returns:
            Path to downloaded local file
        """
        # Parse S3 URI to get filename
        if not s3_uri.startswith('s3://'):
            raise ValueError(f"Invalid S3 URI: {s3_uri}")
        
        file_name = Path(s3_uri).name
        local_path = f"/tmp/{file_name}"
        
        if not data_object_id:
            raise ValueError("data_object_id is required for download")
        
        # Get data object and download link via Nuvla
        print(f"Downloading {s3_uri} to {local_path}")
        data_object = self.nuvla.get(data_object_id)
        download_resp = self.nuvla.operation(data_object, "download")
        download_url = download_resp.data.get('uri')
        
        # Download using presigned URL
        response = requests.get(download_url)
        response.raise_for_status()
        
        # Save to local file
        with open(local_path, 'wb') as f:
            f.write(response.content)
        
        print(f"Downloaded {len(response.content)} bytes")
        return local_path


# Example usage functions
def example_data_ingestion():
    """Example: Ingest multiple telescope data files with raw dataset creation"""
    pipeline = DataPipeline(
        nuvla_endpoint="https://nuvla.io",
        nuvla_key="your-api-key",
        nuvla_secret="your-api-secret",
        s3_bucket="telescope-data-bucket",
        s3_credential="credential/your-s3-credential-id",
        infra_service_id="infrastructure-service/your-infra-service-id"
    )
    
    # Ingest multiple raw telescope observation files
    # Creates one data record per file and one dataset for all files
    result = pipeline.ingest_data(
        local_data_paths=[
            "/path/to/telescope/data1.fits",
            "/path/to/telescope/data2.fits",
            "/path/to/telescope/data3.fits"
        ],
        obs_id="20260123-SUNOBS",
        extra_metadata={
            'telescope': 'Solar-1',
            'observer': 'Dr. Smith'
        },
        create_raw_dataset=True  # Creates single dataset: extract:ObsID="20260123-SUNOBS" and extract:status="raw"
    )
    
    print(f"Data ingested: {len(result['s3_uris'])} files")
    print(f"Record IDs: {result['record_ids']}")
    print(f"Raw Dataset ID: {result['dataset_id']}")


def example_processing_pipeline():
    """Example: Run multi-step processing pipeline"""
    pipeline = DataPipeline(
        nuvla_endpoint="https://nuvla.io",
        nuvla_key="your-api-key",
        nuvla_secret="your-api-secret",
        s3_bucket="telescope-data-bucket",
        s3_credential="credential/your-s3-credential-id",
        infra_service_id="infrastructure-service/your-infra-service-id"
    )
    
    # Define processing steps - each takes list of input paths, returns list of output paths
    def step1(input_paths: List[str]) -> List[str]:
        """Calibration step - processes multiple files"""
        output_paths = []
        for input_path in input_paths:
            output_path = f"/tmp/calibrated_{Path(input_path).name}"
            # Perform calibration processing
            print(f"    Calibrating {Path(input_path).name}")
            # ... calibration logic ...
            # Save result to output_path
            output_paths.append(output_path)
        return output_paths
    
    def step2(input_paths: List[str]) -> List[str]:
        """Image reduction step - could produce different number of outputs"""
        output_paths = []
        for input_path in input_paths:
            output_path = f"/tmp/reduced_{Path(input_path).name}"
            # Perform reduction processing
            print(f"    Reducing {Path(input_path).name}")
            # ... reduction logic ...
            output_paths.append(output_path)
        return output_paths
    
    def step3(input_paths: List[str]) -> List[str]:
        """Analysis step - might combine files or produce summary"""
        # Example: combine all inputs into one analysis output
        output_path = "/tmp/combined_analysis.fits"
        print(f"    Analyzing {len(input_paths)} file(s)")
        # ... analysis logic that processes all files ...
        return [output_path]  # Single output from multiple inputs
    
    # Run pipeline
    result = pipeline.run_pipeline(
        obs_id="20260123-SUNOBS",
        run_id="123",
        processing_steps=[step1, step2, step3],
        step_names=["calibration", "reduction", "analysis"],
        create_run_dataset=True  # Creates a dataset for this run
    )
    
    print(f"Pipeline created records: {result['record_ids']}")
    print(f"Dataset ID: {result['dataset_id']}")


def example_complete_workflow():
    """Example: Complete workflow with raw dataset and pipeline run dataset"""
    pipeline = DataPipeline(
        nuvla_endpoint="https://nuvla.io",
        nuvla_key="your-api-key",
        nuvla_secret="your-api-secret",
        s3_bucket="telescope-data-bucket",
        s3_credential="credential/your-s3-credential-id",
        infra_service_id="infrastructure-service/your-infra-service-id"
    )
    
    obs_id = "20260123-SUNOBS"
    run_id = "123"
    
    # Step 1: Ingest raw data and create a dataset for all raw data from this observation
    # Dataset filter: extract:ObsID="20260123-SUNOBS" and extract:status="raw"
    ingest_result = pipeline.ingest_data(
        local_data_paths=[
            "/path/to/telescope/data1.fits",
            "/path/to/telescope/data2.fits"
        ],
        obs_id=obs_id,
        extra_metadata={'telescope': 'Solar-1'},
        create_raw_dataset=True
    )
    
    print(f"Raw data ingested: {len(ingest_result['record_ids'])} files")
    print(f"Record IDs: {ingest_result['record_ids']}")
    print(f"Raw dataset created: {ingest_result['dataset_id']}")
    
    # Step 2: Run processing pipeline and create a dataset for this specific run
    # Dataset filter: extract:ObsID="20260123-SUNOBS" and extract:RunID="123"
    def step1(input_paths: List[str]) -> List[str]:
        """Process all input files"""
        output_paths = []
        for input_path in input_paths:
            output_path = f"/tmp/calibrated_{Path(input_path).name}"
            # Processing logic...
            output_paths.append(output_path)
        return output_paths
    
    def step2(input_paths: List[str]) -> List[str]:
        """Further processing"""
        output_paths = []
        for input_path in input_paths:
            output_path = f"/tmp/reduced_{Path(input_path).name}"
            # Processing logic...
            output_paths.append(output_path)
        return output_paths
    
    pipeline_result = pipeline.run_pipeline(
        obs_id=obs_id,
        run_id=run_id,
        processing_steps=[step1, step2],
        step_names=["calibration", "reduction"],
        create_run_dataset=True
    )
    
    print(f"Pipeline records: {pipeline_result['record_ids']}")
    print(f"Pipeline run dataset created: {pipeline_result['dataset_id']}")
    
    # Now you have:
    # 1. Raw dataset: all raw data for obs_id (contains multiple files)
    # 2. Run dataset: all processed data for this specific obs_id + run_id combination


if __name__ == "__main__":
    # Example usage
    print("Data Pipeline Module")
    print("Use example_data_ingestion(), example_processing_pipeline(), or example_complete_workflow()")
