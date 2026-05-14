Hướng dẫn chạy:
1. Enrich data (tạo các features mới): chuẩn bị các feature cho model ML.
enrich_for_training_ml.py
-> 1 file enriched data (csv)
2. Chọn ra các rows từ data enriched để làm dataset train-dev-test cho ML.
split_train_test.py
-> 3 file train-dev-test .csv
3. Train model SVM
train_svm.py
-> Ra file model .onnx và file kết quả .json