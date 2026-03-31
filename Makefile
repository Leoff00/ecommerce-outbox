TF := terraform
dup := docker-compose up

tf-plan: 
	$(TF) -chdir=infra/terraform/ plan

tf-apply:
	$(TF) -chdir=infra/terraform/ apply --auto-approve

run-tf: tf-plan tf-apply

deploy-infra: 
	$(dup) --build -d

api:
	go run ./app-api

relay:
	go run ./app-relay

consumer:
	go run ./app-consumer

run-infra: deploy-infra run-tf

create-req:
	sh scripts/requests/request.sh

stress:
	sh scripts/requests/load-test.sh

.PHONY: deploy-infra tf-plan tf-apply run-infra run-app
