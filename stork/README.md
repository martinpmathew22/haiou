<!-- # 1. Build and push Rust backend
cd rust-backend
docker build -t harbor.local/library/rust-backend:latest .
docker push harbor.local/library/rust-backend:latest

# 2. Build and push Rust frontend
cd ../rust-frontend
docker build -t harbor.local/library/rust-frontend:latest .
docker push harbor.local/library/rust-frontend:latest

# 3. Deploy to K3s
kubectl apply -f rust-stack.yaml
kubectl get pods,svc,ingress -n default -l 'app in (rust-backend,rust-frontend)' -->