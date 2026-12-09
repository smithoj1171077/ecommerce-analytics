import kagglehub

path = kagglehub.dataset_download("yasserh/instacart-online-grocery-basket-analysis-dataset")

dataset_path = kagglehub.dataset_download(
    "yasserh/instacart-online-grocery-basket-analysis-dataset", 
    output_dir="./../data/instacart-online-grocery-basket-analysis-dataset"
)