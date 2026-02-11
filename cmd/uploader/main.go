package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

var (
	s3Client *s3.Client
	s3Bucket string
	s3Region string
	wg       sync.WaitGroup
)

func init() {
	flag.StringVar(&s3Bucket, "bucket", "pos-bucket-exemple", "")
	flag.StringVar(&s3Region, "region", "us-east-1", "")
	flag.Parse()

	creds := credentials.NewStaticCredentialsProvider("ACCESS KEY", "SECRET KEY", "")
	fmt.Println(creds)
	config, err := config.LoadDefaultConfig(context.TODO(), config.WithRegion(s3Region), config.WithCredentialsProvider(creds))
	if err != nil {
		panic(err)
	}

	s3Client = s3.NewFromConfig(config)

}

func main() {
	dir, err := os.Open("./tmp")
	if err != nil {
		panic(err)
	}

	defer dir.Close()

	uploadControl := make(chan struct{}, 100)
	errorFileUpload := make(chan string)
	go func() {
		for {
			select {
			case filename := <-errorFileUpload:
				uploadControl <- struct{}{}
				wg.Add(1)
				go uploadFile(filename, uploadControl, errorFileUpload)
			}
		}
	}()

	for {
		files, err := dir.ReadDir(1)
		if err != nil {
			if err == io.EOF {
				break
			}
			fmt.Println("Erro ao ler diretório: %s\n", err)
			continue
		}
		wg.Add(1)
		uploadControl <- struct{}{}
		go uploadFile(files[0].Name(), uploadControl, errorFileUpload)
	}
	wg.Wait()
}

func uploadFile(filename string, uploadControl <-chan struct{}, errorFileUpload chan<- string) {
	defer wg.Done()
	completeFileName := fmt.Sprintf("./tmp/%s", filename)

	fmt.Printf("Começando o upload do arquivo %s no bucket %s\n", filename, s3Bucket)

	f, err := os.Open(completeFileName)
	if err != nil {
		fmt.Printf("Erro abrindo o arquivo %s\n", completeFileName)
		<-uploadControl
		errorFileUpload <- filename
		return
	}

	defer f.Close()

	_, err = s3Client.PutObject(context.TODO(),
		&s3.PutObjectInput{
			Bucket: aws.String(s3Bucket),
			Key:    aws.String(filename),
			Body:   f,
		})

	if err != nil {
		fmt.Printf("Erro upload arquivo %s :%s\n", completeFileName, err)
		<-uploadControl
		errorFileUpload <- filename
		return
	}

	fmt.Printf("Upload com sucesso do arquivo %s\n", completeFileName)
	<-uploadControl

}
