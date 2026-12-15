<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

final class Response {
	public const array REASONS = array(100=>'Continue',101=>'Switching Protocols',103=>'Early Hints',200=>'OK',201=>'Created',202=>'Accepted',203=>'Non-Authoritative Information',204=>'No Content',205=>'Reset Content',206=>'Partial Content',300=>'Multiple Choices',301=>'Moved Permanently',302=>'Found',303=>'See Other',304=>'Not Modified',307=>'Temporary Redirect',308=>'Permanent Redirect',400=>'Bad Request',401=>'Unauthorized',402=>'Payment Required',403=>'Forbidden',404=>'Not Found',405=>'Method Not Allowed',406=>'Not Acceptable',407=>'Proxy Authentication Required',408=>'Request Timeout',409=>'Conflict',410=>'Gone',411=>'Length Required',412=>'Precondition Failed',413=>'Content Too Large',414=>'URI Too Long',415=>'Unsupported Media Type',416=>'Range Not Satisfiable',417=>'Expectation Failed',418=>'I\'m a teapot',421=>'Misdirected Request',422=>'Unprocessable Content',425=>'Too Early',426=>'Upgrade Required',428=>'Precondition Required',429=>'Too Many Requests',431=>'Request Header Fields Too Large',451=>'Unavailable For Legal Reasons',500=>'Internal Server Error',501=>'Not Implemented',502=>'Bad Gateway',503=>'Service Unavailable',504=>'Gateway Timeout',505=>'HTTP Version Not Supported');

	private Headers $headers;
	private Body $body;
	private ? string $reason;
	public string $version = '1.1';
	public ? Request $request = null;
	public ? Response $previous = null;
	public ? \Closure $upgrade = null;
	public ? \Closure $decoder = null;
	public array $info = array();

	public function __construct(private int $status = 200,Headers | iterable $headers = array(),mixed $body = null,? string $reason = null){
		$this->setStatus($status,$reason);
		$this->headers = Headers::from($headers);
		$this->body = Body::from($body);
	}
	public static function text(string $content,int $status = 200,Headers | iterable $headers = array()) : self {
		return new self($status,Headers::from($headers)->default('content-type','text/plain; charset=utf-8'),$content);
	}
	public static function html(string $content,int $status = 200,Headers | iterable $headers = array()) : self {
		return new self($status,Headers::from($headers)->default('content-type','text/html; charset=utf-8'),$content);
	}
	public static function json(mixed $data,int $status = 200,Headers | iterable $headers = array(),int $flags = 0) : self {
		return new self($status,Headers::from($headers)->default('content-type','application/json'),json_encode($data,$flags | JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE));
	}
	public static function redirect(Uri | string $location,int $status = 302,Headers | iterable $headers = array()) : self {
		return new self($status,Headers::from($headers)->set('location',strval($location)));
	}
	public static function empty(int $status = 204,Headers | iterable $headers = array()) : self {
		return new self($status,$headers);
	}
	public static function stream(mixed $source,int $status = 200,Headers | iterable $headers = array(),? int $length = null) : self {
		return new self($status,Headers::from($headers)->default('content-type','application/octet-stream'),Body::from($source,$length));
	}
	public static function file(string $path,int $status = 200,Headers | iterable $headers = array(),? string $download = null) : self {
		$headers = Headers::from($headers)->default('content-type',StaticFiles::type($path));
		if(is_null($download) === false){
			$headers->set('content-disposition','attachment; filename="'.addcslashes($download,'"\\').'"');
		}
		return new self($status,$headers,Body::file($path));
	}
	public function getStatus() : int {
		return $this->status;
	}
	public function setStatus(int $status,? string $reason = null) : self {
		if($status < 100 or $status > 999){
			throw new \InvalidArgumentException('Invalid HTTP status');
		}
		if(is_null($reason) === false and preg_match('/[\r\n]/',$reason)){
			throw new \InvalidArgumentException('Invalid reason phrase');
		}
		$this->status = $status;
		$this->reason = $reason;
		return $this;
	}
	public function getReason() : string {
		return $this->reason ?? self::REASONS[$this->status] ?? strval(null);
	}
	public function getHeaders() : Headers {
		return $this->headers;
	}
	public function getHeader(string $name,? string $default = null) : ? string {
		return $this->headers->get($name,$default);
	}
	public function hasHeader(string $name) : bool {
		return $this->headers->has($name);
	}
	public function setHeader(string $name,string | int | float | array $value) : self {
		$this->headers->set($name,$value);
		return $this;
	}
	public function addHeader(string $name,string | int | float $value) : self {
		$this->headers->add($name,$value);
		return $this;
	}
	public function removeHeader(string ...$names) : self {
		$this->headers->remove(...$names);
		return $this;
	}
	public function getBody() : Body {
		return $this->body;
	}
	public function setBody(mixed $body) : self {
		$this->body = Body::from($body);
		return $this;
	}
	public function getVersion() : string {
		return $this->version;
	}
	public function getContentType() : ? string {
		return Headers::parameters(strval($this->headers->first('content-type')))[0] ?? null;
	}
	public function read(int $limit = 0) : string {
		return $this->body->buffer($limit);
	}
	public function buffer(int $limit = 0) : self {
		if($this->body->isBuffered() === false){
			$trailers = $this->body->getTrailers();
			$content = $this->body->buffer($limit);
			$this->body = Body::from($content)->setTrailers($this->body->getTrailers() + $trailers);
		}
		return $this;
	}
	public function decode(int $limit = 0) : mixed {
		return is_null($this->decoder) ? $this->body->json(true,$limit) : call_user_func($this->decoder,$this,$limit);
	}
	public function getTrailers() : array {
		return $this->body->getTrailers();
	}
	public function getCookies() : array {
		$cookies = array();
		foreach($this->headers->all('set-cookie') as $line){
			$cookie = Cookie::parse($line,$this->request?->getUri());
			is_null($cookie) || $cookies[$cookie->name] = $cookie;
		}
		return $cookies;
	}
	public function setCookie(Cookie | string $cookie,string $value = '',? int $expires = null,string $path = '/',string $domain = '',bool $secure = false,bool $httpOnly = true,? string $sameSite = 'Lax',? int $maxAge = null) : self {
		$cookie = $cookie instanceof Cookie ? $cookie : new Cookie($cookie,$value,$expires,$domain,$path,$secure,$httpOnly,$sameSite,maxAge : $maxAge);
		$this->headers->add('set-cookie',strval($cookie));
		return $this;
	}
	public function clearCookie(string $name,string $path = '/',string $domain = '') : self {
		return $this->setCookie($name,strval(null),0,$path,$domain,maxAge : 0);
	}
	public function getRequest() : ? Request {
		return $this->request;
	}
	public function getPrevious() : ? Response {
		return $this->previous;
	}
	public function getInfo(? string $name = null) : mixed {
		return is_null($name) ? $this->info : ($this->info[$name] ?? null);
	}
	public function isOk() : bool {
		return $this->status >= 200 and $this->status < 300;
	}
	public function isRedirect() : bool {
		return in_array($this->status,array(301,302,303,307,308),true) and $this->headers->has('location');
	}
	public function throw() : self {
		if($this->status >= 400){
			throw new HttpError('The server answered with the status '.$this->status.chr(32).$this->getReason(),$this->status,null,in_array($this->status,array(408,425,429,500,502,503,504),true),$this);
		}
		return $this;
	}
	public function __clone() : void {
		$this->headers = clone $this->headers;
	}
}

?>