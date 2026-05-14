cd Main-Pipeline/tools/_producers/

raw_data_dir="/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1"
mkdir -p "${raw_data_dir}"
kaggle datasets download ealaxi/paysim1 \
  -p "${raw_data_dir}" \
  --unzip
