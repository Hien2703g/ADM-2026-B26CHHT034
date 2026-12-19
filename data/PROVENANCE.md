# Dữ liệu đầu vào

Gói starter bao gồm `data/raw/hour.csv` **dữ liệu mô phỏng, được tạo bằng scripts/generate_data.py** (seed=2026, 17.544 quan sát theo giờ trong 2011-2012). Dữ liệu được thiết kế để chạy thực hành ngoại tuyến và có trường tương tự UCI Bike Sharing; không phải dữ liệu khảo sát thực tế.

Muốn thay bằng dữ liệu thật: truy cập https://archive.ics.uci.edu/dataset/275/bike-sharing-dataset, tải file ZIP và chép `hour.csv` vào `data/raw/hour.csv`; giữ nguyên tên, không chạy generate_data.py --force sau đó. Phải ghi nguồn:
Fanaee-T, H. (2013). Bike Sharing [Dataset]. UCI Machine Learning Repository. DOI: 10.24432/C5W894. License: CC BY 4.0.

File `lake/scale_demo` là dữ liệu bản sao, chỉ để test khả năng xử lý chứ không phải 175.440 quan sát độc lập.
