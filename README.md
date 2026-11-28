# Prime Time Travelers


-----
get the kaggle data set: 
- make a kaggle account
- generate an API token, choose "Or save it to ~/.kaggle/access_token, where the client will read it automatically:"
- careful, it's almost 2 Gb

python3 -m venv env
source env/bin/activate 
pip install kaggle
pip install six


kaggle datasets download -d elemento/nyc-yellow-taxi-trip-data --unzip
deactivate