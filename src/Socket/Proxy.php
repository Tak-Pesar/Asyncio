<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Socket;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\CancelledError;

final class Proxy {
	public const array PORTS = array('socks5'=>1080,'socks5h'=>1080,'socks4'=>1080,'socks4a'=>1080,'http'=>8080,'https'=>443);
	public const array ALIASES = array('socks'=>'socks5','socks5s'=>'socks5+tls','socks5hs'=>'socks5h+tls','socks4s'=>'socks4+tls','socks4as'=>'socks4a+tls','http+tls'=>'https','connect'=>'http');
	public const array REDIRECTS = array(301,302,303,305,307,308);
	public const array SOCKS5 = array(1=>'general failure',2=>'connection not allowed by the ruleset',3=>'network unreachable',4=>'host unreachable',5=>'connection refused',6=>'TTL expired',7=>'command not supported',8=>'address type not supported');
	public const array SOCKS4 = array(0x5b=>'request rejected or failed',0x5c=>'the proxy could not reach identd on the client',0x5d=>'identd reported a different user');

	private static array $learned = array();

	public readonly string $scheme;
	public readonly bool $secure;
	public readonly bool $bare;

	public function __construct(string $scheme,public readonly string $host,public readonly int $port,#[\SensitiveParameter] public readonly ? string $username = null,#[\SensitiveParameter] public readonly ? string $password = null,public readonly ? TlsContext $tls = null,? bool $bare = null){
		list($this->scheme,$this->secure) = self::scheme($scheme);
		if($host === strval(null) or $port < 1 or $port > 65535){
			throw new \InvalidArgumentException('Invalid proxy address !');
		}
		$this->bare = $bare ?? isset(self::$learned[strval($this)]);
	}
	public static function scheme(string $scheme) : array {
		$name = str_replace(chr(45),chr(43),strtolower(trim($scheme)));
		$name = self::ALIASES[$name] ?? $name;
		$secure = boolval($name === 'https' or str_ends_with($name,'+tls'));
		$name = str_ends_with($name,'+tls') ? substr($name,0,-4) : $name;
		if(array_key_exists($name,self::PORTS) === false){
			throw new \InvalidArgumentException('Unknown proxy scheme '.$scheme.' !');
		}
		return array($name,$secure);
	}
	public static function parse(string $uri,? TlsContext $tls = null,? string $scheme = null) : self {
		$rest = trim($uri);
		if(preg_match('~^([a-z][a-z0-9+.-]*)://(.*)$~is',$rest,$match) === 1){
			list($scheme,$rest) = array($match[1],$match[2]);
		}
		if(is_null($scheme) or $rest === strval(null)){
			throw new \InvalidArgumentException('Invalid proxy URI !');
		}
		$username = $password = null;
		$at = strrpos($rest,chr(64));
		if($at !== false){
			list($username,$password) = array_pad(explode(chr(58),substr($rest,0,$at),2),2,null);
			$rest = substr($rest,$at + 1);
		}
		$rest = strval(preg_split('~[/?#]~',$rest,2)[0]);
		$port = null;
		if(preg_match('~^\[([^\]]+)\](?::(\d+))?$~',$rest,$match) === 1){
			list($host,$port) = array($match[1],$match[2] ?? null);
		} else if(filter_var($rest,FILTER_VALIDATE_IP,FILTER_FLAG_IPV6)){
			$host = $rest;
		} else if(is_null($username) and preg_match('~^([^:]+):(\d+):([^:]*):(.*)$~s',$rest,$match) === 1){
			list($host,$port,$username,$password) = array_slice($match,1);
		} else if(preg_match('~^([^:]+)(?::(\d+))?$~',$rest,$match) === 1){
			list($host,$port) = array($match[1],$match[2] ?? null);
		} else {
			throw new \InvalidArgumentException('Invalid proxy URI !');
		}
		return new self($scheme,$host,intval($port ?? self::PORTS[self::scheme($scheme)[0]]),is_null($username) ? null : rawurldecode($username),is_null($password) ? null : rawurldecode($password),$tls);
	}
	public function context() : ? TlsContext {
		if($this->secure === false){
			return null;
		}
		$context = $this->tls ?? new TlsContext;
		return is_null($context->peerName) ? $context->withPeerName($this->host) : $context;
	}
	public function tunnel(StreamSocket $socket,string $host,int $port,float $timeout = -1,? Cancellation $cancellation = null) : void {
		try {
			if($this->secure){
				$socket->setupTls($this->context(),false,$timeout,$cancellation);
			}
			match($this->scheme){
				'socks5','socks5h' => $this->socks5($socket,$host,$port,$timeout,$cancellation),
				'socks4','socks4a' => $this->socks4($socket,$host,$port,$timeout,$cancellation),
				'http','https' => $this->http($socket,$host,$port,$timeout,$cancellation)
			};
		} catch(ConnectError | TimeoutError | CancelledError $error){
			throw $error;
		} catch(\RuntimeException $error){
			throw new ProxyError('The proxy '.$this.' failed , '.$error->getMessage(),false,null,$error);
		}
	}
	private function socks5(StreamSocket $socket,string $host,int $port,float $timeout,? Cancellation $cancellation) : void {
		$username = strval($this->username);
		$password = strval($this->password);
		if(strlen($username) > 255 or strlen($password) > 255){
			throw new ProxyError('The SOCKS5 credentials are longer than 255 bytes',true);
		}
		$methods = $username === strval(null) ? chr(0) : chr(0).chr(2);
		$this->send($socket,chr(5).chr(strlen($methods)).$methods,$timeout,$cancellation);
		$choice = $this->receive($socket,2,$timeout,$cancellation);
		if($choice[0] !== chr(5)){
			throw new ProxyError('The proxy '.$this.' does not speak SOCKS5',true);
		} else if($choice[1] === chr(2) and $username !== strval(null)){
			$this->send($socket,chr(1).chr(strlen($username)).$username.chr(strlen($password)).$password,$timeout,$cancellation);
			$status = $this->receive($socket,2,$timeout,$cancellation);
			if($status[1] !== chr(0)){
				throw new ProxyError('The SOCKS5 proxy rejected the credentials',true,ord($status[1]));
			}
		} else if($choice[1] !== chr(0)){
			throw new ProxyError($choice[1] === chr(2) ? 'The SOCKS5 proxy requires a user name and a password' : 'The SOCKS5 proxy accepts none of the offered authentication methods',true,ord($choice[1]));
		}
		$binary = @inet_pton($host);
		if($binary === false){
			if(strlen($host) > 255){
				throw new ProxyError('The host name is too long for SOCKS5',true);
			}
			$address = chr(3).chr(strlen($host)).$host;
		} else {
			$address = chr(strlen($binary) === 4 ? 1 : 4).$binary;
		}
		$this->send($socket,chr(5).chr(1).chr(0).$address.pack('n',$port),$timeout,$cancellation);
		$reply = $this->receive($socket,4,$timeout,$cancellation);
		if($reply[0] !== chr(5)){
			throw new ProxyError('The proxy '.$this.' does not speak SOCKS5',true);
		} else if($reply[1] !== chr(0)){
			$code = ord($reply[1]);
			throw new ProxyError('The SOCKS5 proxy could not connect , '.(self::SOCKS5[$code] ?? 'error '.$code),in_array($code,array(2,7,8),true),$code);
		}
		$this->receive($socket,match(ord($reply[3])){
			1 => 6,
			4 => 18,
			3 => ord($this->receive($socket,1,$timeout,$cancellation)) + 2,
			default => throw new ProxyError('The SOCKS5 proxy sent an unknown address type',true)
		},$timeout,$cancellation);
	}
	private function socks4(StreamSocket $socket,string $host,int $port,float $timeout,? Cancellation $cancellation) : void {
		$binary = @inet_pton($host);
		if($binary !== false and strlen($binary) !== 4){
			throw new ProxyError('SOCKS4 can not reach IPv6 addresses',true);
		} else if($binary === false and $this->scheme === 'socks4'){
			throw new ProxyError('SOCKS4 needs an IPv4 address , use socks4a for host names',true);
		} else if(str_contains(strval($this->username).$host,chr(0))){
			throw new ProxyError('The SOCKS4 user and host can not contain a null byte',true);
		}
		$request = chr(4).chr(1).pack('n',$port).($binary === false ? chr(0).chr(0).chr(0).chr(1) : $binary).strval($this->username).chr(0).($binary === false ? $host.chr(0) : strval(null));
		$this->send($socket,$request,$timeout,$cancellation);
		$reply = $this->receive($socket,8,$timeout,$cancellation);
		$code = ord($reply[1]);
		if(in_array($code,array(0x5a,0x5b,0x5c,0x5d),true) === false){
			throw new ProxyError('The proxy '.$this.' does not speak SOCKS4',true);
		} else if($code !== 0x5a){
			throw new ProxyError('The SOCKS4 proxy could not connect , '.self::SOCKS4[$code],$code !== 0x5b,$code);
		}
	}
	private function http(StreamSocket $socket,string $host,int $port,float $timeout,? Cancellation $cancellation) : void {
		$authority = (str_contains($host,chr(58)) ? chr(91).$host.chr(93) : $host).chr(58).$port;
		$request = $this->bare ? 'CONNECT '.$authority.' HTTP/1.0'."\r\n" : 'CONNECT '.$authority.' HTTP/1.1'."\r\n".'Host: '.$authority."\r\n";
		if(is_null($this->username) === false){
			$request .= 'Proxy-Authorization: Basic '.base64_encode($this->username.chr(58).strval($this->password))."\r\n";
		}
		$this->send($socket,$request.'Proxy-Connection: Keep-Alive'."\r\n\r\n",$timeout,$cancellation);
		$header = strval(null);
		while(str_ends_with($header,"\r\n\r\n") === false and str_ends_with($header,"\n\n") === false){
			if(strlen($header) > 8192){
				throw new ProxyError('The proxy response header is too large',true);
			} else if(strlen($header) === 5 and $header !== 'HTTP/'){
				throw new ProxyError('The proxy '.$this.' answered with an invalid response , it does not speak HTTP',true);
			}
			$header .= $this->receive($socket,1,$timeout,$cancellation);
		}
		if(preg_match('~^HTTP/\d(?:\.\d)?\s+(\d{3})(?:[ \t]+([^\r\n]*))?~',$header,$match) !== 1){
			throw new ProxyError('The proxy '.$this.' answered with an invalid response',true);
		}
		$status = intval($match[1]);
		$reason = trim(strval($match[2] ?? null));
		if($status === 407 or $status === 401){
			throw new ProxyError(is_null($this->username) ? 'The proxy requires authentication' : 'The proxy requires authentication , it rejected the credentials',true,$status);
		} else if($status < 200 or $status > 299){
			$location = (in_array($status,self::REDIRECTS,true) and preg_match('~^Location[ \t]*:[ \t]*([^\r\n]*)~mi',$header,$match) === 1) ? trim($match[1]) : strval(null);
			$note = match(true){
				$location === strval(null) => strval(null),
				self::local(trim(strval(parse_url($location,PHP_URL_HOST)),'[]')) and self::local($this->host) === false => ' , it redirects to the private address '.$location.' which is not followed',
				default => ' , it redirects to '.$location
			};
			throw new ProxyError('The proxy refused the tunnel with the status '.$status.($reason === strval(null) ? strval(null) : chr(32).$reason).$note,in_array($status,array(400,403,405,501,505,...self::REDIRECTS),true),$status,null,$location === strval(null) ? null : $location);
		} else if($this->bare){
			self::$learned[strval($this)] = true;
		}
	}
	public function bare() : ? self {
		return (in_array($this->scheme,array('http','https'),true) and $this->bare === false) ? new self($this->scheme,$this->host,$this->port,$this->username,$this->password,$this->tls,true) : null;
	}
	private static function local(string $host) : bool {
		return boolval(strcasecmp($host,'localhost') === 0 or (filter_var($host,FILTER_VALIDATE_IP) !== false and filter_var($host,FILTER_VALIDATE_IP,FILTER_FLAG_NO_PRIV_RANGE | FILTER_FLAG_NO_RES_RANGE) === false));
	}
	public function redirect(string $location) : ? self {
		$parts = parse_url(trim($location));
		$scheme = strtolower(strval($parts['scheme'] ?? null));
		if(is_array($parts) === false or isset($parts['host']) === false or in_array($this->scheme,array('http','https'),true) === false or in_array($scheme,array('http','https'),true) === false){
			return null;
		}
		$host = trim($parts['host'],'[]');
		$port = intval($parts['port'] ?? ($scheme === 'https' ? 443 : 80));
		$same = boolval(strcasecmp($host,$this->host) === 0);
		if($port < 1 or $port > 65535 or ($same and $port === $this->port and $scheme === $this->scheme) or (self::local($host) and self::local($this->host) === false)){
			return null;
		}
		list($username,$password) = match(true){
			isset($parts['user']) => array(rawurldecode($parts['user']),isset($parts['pass']) ? rawurldecode($parts['pass']) : null),
			$same => array($this->username,$this->password),
			default => array(null,null)
		};
		return new self($scheme,$host,$port,$username,$password,$this->tls);
	}
	private function send(StreamSocket $socket,string $data,float $timeout,? Cancellation $cancellation) : void {
		if($socket->write($data,$timeout,0,$cancellation) !== strlen($data)){
			throw new ProxyError('The proxy '.$this.' closed the connection');
		}
	}
	private function receive(StreamSocket $socket,int $length,float $timeout,? Cancellation $cancellation) : string {
		$data = strval(null);
		while(strlen($data) < $length){
			$chunk = $socket->read($length - strlen($data),$timeout,0,$cancellation);
			if($chunk === false or $chunk === strval(null)){
				throw new ProxyError('The proxy '.$this.' closed the connection');
			}
			$data .= $chunk;
		}
		return $data;
	}
	public function needsRemoteDns() : bool {
		return in_array($this->scheme,array('socks4','socks5'),true) === false;
	}
	public function __toString() : string {
		return (($this->secure and $this->scheme !== 'https') ? $this->scheme.'+tls' : $this->scheme).'://'.(str_contains($this->host,chr(58)) ? chr(91).$this->host.chr(93) : $this->host).chr(58).$this->port;
	}
}

?>
