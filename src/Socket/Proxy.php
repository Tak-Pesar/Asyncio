<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Socket;

use Tak\Asyncio\Cancellation;

final class Proxy {
	public const array PORTS = array('socks5'=>1080,'socks5h'=>1080,'socks4'=>1080,'socks4a'=>1080,'http'=>8080,'https'=>443);

	public function __construct(public readonly string $scheme,public readonly string $host,public readonly int $port,#[\SensitiveParameter] public readonly ? string $username = null,#[\SensitiveParameter] public readonly ? string $password = null,public readonly ? TlsContext $tls = null){
		if(array_key_exists($scheme,self::PORTS) === false){
			throw new \InvalidArgumentException('Unknown proxy scheme '.$scheme.' !');
		}
	}
	public static function parse(string $uri,? TlsContext $tls = null) : self {
		$parts = parse_url($uri);
		if($parts === false or isset($parts['scheme'],$parts['host']) === false){
			throw new \InvalidArgumentException('Invalid proxy URI !');
		}
		$scheme = strtolower($parts['scheme']);
		return new self($scheme,trim($parts['host'],'[]'),intval($parts['port'] ?? self::PORTS[$scheme] ?? 0),isset($parts['user']) ? rawurldecode($parts['user']) : null,isset($parts['pass']) ? rawurldecode($parts['pass']) : null,$tls);
	}
	public function tunnel(StreamSocket $socket,string $host,int $port,float $timeout = -1,? Cancellation $cancellation = null) : void {
		if($this->scheme === 'https'){
			$context = clone ($this->tls ?? new TlsContext);
			if(is_null($context->peerName) and filter_var($this->host,FILTER_VALIDATE_IP) === false){
				$context->peerName = $this->host;
			}
			$socket->setupTls($context,false,$timeout,$cancellation);
		}
		match($this->scheme){
			'socks5','socks5h' => $this->socks5($socket,$host,$port,$timeout,$cancellation),
			'socks4','socks4a' => $this->socks4($socket,$host,$port,$timeout,$cancellation),
			'http','https' => $this->http($socket,$host,$port,$timeout,$cancellation)
		};
	}
	private function socks5(StreamSocket $socket,string $host,int $port,float $timeout,? Cancellation $cancellation) : void {
		$methods = is_null($this->username) ? chr(0) : chr(0).chr(2);
		$this->send($socket,chr(5).chr(strlen($methods)).$methods,$timeout,$cancellation);
		$choice = $this->receive($socket,2,$timeout,$cancellation);
		if($choice[0] !== chr(5)){
			throw new ConnectError('The proxy does not speak SOCKS5');
		} else if($choice[1] === chr(2)){
			$username = strval($this->username);
			$password = strval($this->password);
			if(strlen($username) > 255 or strlen($password) > 255){
				throw new ConnectError('The SOCKS5 credentials are longer than 255 bytes');
			}
			$this->send($socket,chr(1).chr(strlen($username)).$username.chr(strlen($password)).$password,$timeout,$cancellation);
			$status = $this->receive($socket,2,$timeout,$cancellation);
			if($status[1] !== chr(0)){
				throw new ConnectError('The SOCKS5 proxy rejected the credentials');
			}
		} else if($choice[1] !== chr(0)){
			throw new ConnectError('The SOCKS5 proxy accepts none of the offered authentication methods');
		}
		$binary = @inet_pton($host);
		if($binary === false){
			if(strlen($host) > 255){
				throw new ConnectError('The host name is too long for SOCKS5');
			}
			$address = chr(3).chr(strlen($host)).$host;
		} else {
			$address = chr(strlen($binary) === 4 ? 1 : 4).$binary;
		}
		$this->send($socket,chr(5).chr(1).chr(0).$address.pack('n',$port),$timeout,$cancellation);
		$reply = $this->receive($socket,4,$timeout,$cancellation);
		if($reply[0] !== chr(5) or $reply[1] !== chr(0)){
			$reasons = array(1=>'general failure',2=>'connection not allowed by the ruleset',3=>'network unreachable',4=>'host unreachable',5=>'connection refused',6=>'TTL expired',7=>'command not supported',8=>'address type not supported');
			throw new ConnectError('The SOCKS5 proxy could not connect , '.($reasons[ord($reply[1])] ?? 'error '.ord($reply[1])));
		}
		$this->receive($socket,match(ord($reply[3])){
			1 => 6,
			4 => 18,
			3 => ord($this->receive($socket,1,$timeout,$cancellation)) + 2,
			default => throw new ConnectError('The SOCKS5 proxy sent an unknown address type')
		},$timeout,$cancellation);
	}
	private function socks4(StreamSocket $socket,string $host,int $port,float $timeout,? Cancellation $cancellation) : void {
		$binary = @inet_pton($host);
		if($binary !== false and strlen($binary) !== 4){
			throw new ConnectError('SOCKS4 can not reach IPv6 addresses');
		}
		$request = chr(4).chr(1).pack('n',$port).($binary === false ? chr(0).chr(0).chr(0).chr(1) : $binary).strval($this->username).chr(0).($binary === false ? $host.chr(0) : strval(null));
		$this->send($socket,$request,$timeout,$cancellation);
		$reply = $this->receive($socket,8,$timeout,$cancellation);
		if($reply[1] !== chr(0x5a)){
			throw new ConnectError('The SOCKS4 proxy rejected the request with the code '.ord($reply[1]));
		}
	}
	private function http(StreamSocket $socket,string $host,int $port,float $timeout,? Cancellation $cancellation) : void {
		$authority = (str_contains($host,chr(58)) ? chr(91).$host.chr(93) : $host).chr(58).$port;
		$request = 'CONNECT '.$authority.' HTTP/1.1'."\r\n".'Host: '.$authority."\r\n";
		if(is_null($this->username) === false){
			$request .= 'Proxy-Authorization: Basic '.base64_encode($this->username.chr(58).strval($this->password))."\r\n";
		}
		$this->send($socket,$request.'Proxy-Connection: Keep-Alive'."\r\n\r\n",$timeout,$cancellation);
		$header = strval(null);
		while(str_ends_with($header,"\r\n\r\n") === false){
			if(strlen($header) > 8192){
				throw new ConnectError('The proxy response header is too large');
			}
			$header .= $this->receive($socket,1,$timeout,$cancellation);
		}
		if(preg_match('~^HTTP/\d\.\d\s+(\d{3})~',$header,$match) !== 1){
			throw new ConnectError('The proxy answered with an invalid response');
		} else if($match[1] === '407'){
			throw new ConnectError('The proxy requires authentication');
		} else if($match[1][0] !== '2'){
			throw new ConnectError('The proxy refused the tunnel with the status '.$match[1]);
		}
	}
	private function send(StreamSocket $socket,string $data,float $timeout,? Cancellation $cancellation) : void {
		if($socket->write($data,$timeout,0,$cancellation) !== strlen($data)){
			throw new ConnectError('The proxy closed the connection');
		}
	}
	private function receive(StreamSocket $socket,int $length,float $timeout,? Cancellation $cancellation) : string {
		$data = strval(null);
		while(strlen($data) < $length){
			$chunk = $socket->read($length - strlen($data),$timeout,0,$cancellation);
			if($chunk === false or $chunk === strval(null)){
				throw new ConnectError('The proxy closed the connection');
			}
			$data .= $chunk;
		}
		return $data;
	}
	public function needsRemoteDns() : bool {
		return $this->scheme !== 'socks4';
	}
	public function __toString() : string {
		return $this->scheme.'://'.(str_contains($this->host,chr(58)) ? chr(91).$this->host.chr(93) : $this->host).chr(58).$this->port;
	}
}

?>