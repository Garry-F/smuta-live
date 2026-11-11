package main

type Member struct {
	Username string `json:"username"`
	Avatar   string `json:"avatar_url"`
	IsAdmin  bool   `json:"is_admin"`
}

type Message struct {
	Author        Member `json:"author"`
	Text          string `json:"text"`
	IsNotify      bool   `json:"is_notify"`
	AttachmentURL string `json:"attachment_url"`
}

type Chat struct {
	Title    string    `json:"title"`
	Members  []Member  `json:"members"`
	Messages []Message `json:"messages"`
}

type Messanger struct {
	chat          Chat
	messagesQueue []Message
}
