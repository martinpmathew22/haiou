
kubectl exec deploy/mongodb -n monitoring -- \
  mongosh "mongodb://admin:secretpassword@localhost:27017/ecommerce?authSource=admin" \
  --quiet \
  --eval "$(cat products.validator.js)"

kubectl exec -i deploy/mongodb -n monitoring -- \
  mongoimport \
  --uri="mongodb://admin:secretpassword@localhost:27017/ecommerce?authSource=admin" \
  --collection=products \
  --jsonArray \
  --mode=upsert \
  --upsertFields=sku < products.json