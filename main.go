package main

import (
	"log"
	"net/http"
   
)

func main(){
   startAPI()
   log.Fatal(http.ListenAndServe(":8000",nil))
}

func startAPI(){
   manager := NewManager()
   http.Handle("/",http.FileServer(http.Dir("./front-end")))
   http.HandleFunc("/ws",manager.serverWs)
} 