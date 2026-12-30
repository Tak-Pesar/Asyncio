<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Socket;

final class TlsContext {
	public function __construct(
		public ? string $certificateFile = null,
		public ? string $privateKeyFile = null,
		public bool $verifyPeer = true,
		public bool $verifyPeerName = true,
		public ? string $peerName = null,
		public int $securityLevel = 2,
		public ? string $caFile = null,
		public string $ciphers = 'DEFAULT',
		public array $alpn = array(),
		public ? string $caPath = null,
		public ? string $passphrase = null,
		public bool $allowSelfSigned = false,
		public int $verifyDepth = 10,
		public string $minVersion = '1.2',
		public array $sniCertificates = array(),
		public ? string $fingerprint = null,
		public bool $capturePeer = false
	){
		if($this->certificateFile !== null and file_exists($this->certificateFile) === false){
			throw new \InvalidArgumentException('Certificate file not found : '.$this->certificateFile);
		}
		if($this->privateKeyFile !== null and file_exists($this->privateKeyFile) === false){
			throw new \InvalidArgumentException('Private key file not found : '.$this->privateKeyFile);
		}
		if($this->privateKeyFile !== null and $this->certificateFile === null){
			throw new \LogicException('A private key was provided, but no certificate file was specified');
		}
		if($this->caFile !== null and file_exists($this->caFile) === false){
			throw new \InvalidArgumentException('CA file not found : '.$this->caFile);
		}
		if($this->caPath !== null and is_dir($this->caPath) === false){
			throw new \InvalidArgumentException('CA directory not found : '.$this->caPath);
		}
		if($this->securityLevel < 0 or $this->securityLevel > 5){
			throw new \InvalidArgumentException('Security level must be between 0 and 5');
		}
		if(in_array($this->minVersion,array('1.0','1.1','1.2','1.3'),true) === false){
			throw new \InvalidArgumentException('The minimum TLS version must be 1.0 , 1.1 , 1.2 or 1.3');
		}
		foreach($this->alpn as $protocol){
			if(is_string($protocol) === false or $protocol === strval(null) or strlen($protocol) > 255){
				throw new \InvalidArgumentException('Invalid ALPN protocol !');
			}
		}
	}
	public function withPeerName(? string $peerName) : self {
		$context = clone $this;
		$context->peerName = $peerName;
		return $context;
	}
	public function withAlpn(string ...$protocols) : self {
		$context = clone $this;
		$context->alpn = $protocols;
		return $context;
	}
	public function isAddress() : bool {
		return is_null($this->peerName) === false and filter_var($this->peerName,FILTER_VALIDATE_IP) !== false;
	}
	public function requiresStream(bool $server = false) : bool {
		return boolval($server or $this->alpn or $this->sniCertificates or $this->fingerprint or $this->capturePeer or ($this->verifyPeerName and $this->isAddress()) or (extension_loaded('swoole') and defined('SWOOLE_SSL') === false));
	}
	public function getCryptoMethod(bool $server = false) : int {
		$versions = array(
			'1.0'=>$server ? STREAM_CRYPTO_METHOD_TLSv1_0_SERVER : STREAM_CRYPTO_METHOD_TLSv1_0_CLIENT,
			'1.1'=>$server ? STREAM_CRYPTO_METHOD_TLSv1_1_SERVER : STREAM_CRYPTO_METHOD_TLSv1_1_CLIENT,
			'1.2'=>$server ? STREAM_CRYPTO_METHOD_TLSv1_2_SERVER : STREAM_CRYPTO_METHOD_TLSv1_2_CLIENT,
			'1.3'=>$server ? STREAM_CRYPTO_METHOD_TLSv1_3_SERVER : STREAM_CRYPTO_METHOD_TLSv1_3_CLIENT
		);
		$method = 0;
		foreach($versions as $version => $flag){
			if(version_compare($version,$this->minVersion,'>=')){
				$method |= $flag;
			}
		}
		return $method;
	}
	public function toStreamContext(bool $server = false) : array {
		return [
			'ssl' => array_filter([
				'local_cert' => $this->certificateFile,
				'local_pk' => $this->privateKeyFile,
				'passphrase' => $this->passphrase,
				'verify_peer' => $server ? boolval($this->verifyPeer and ($this->caFile or $this->caPath)) : $this->verifyPeer,
				'verify_peer_name' => $server ? false : $this->verifyPeerName,
				'allow_self_signed' => $this->allowSelfSigned,
				'verify_depth' => $this->verifyDepth,
				'peer_name' => $this->peerName,
				'cafile' => $this->caFile,
				'capath' => $this->caPath,
				'ciphers' => $this->ciphers,
				'security_level' => $this->securityLevel,
				'alpn_protocols' => empty($this->alpn) ? null : implode(chr(44),$this->alpn),
				'SNI_enabled' => $server or $this->isAddress() === false,
				'SNI_server_certs' => ($server and $this->sniCertificates) ? $this->sniCertificates : null,
				'peer_fingerprint' => is_null($this->fingerprint) ? null : array('sha256'=>strtolower(str_replace(chr(58),strval(null),$this->fingerprint))),
				'disable_compression' => true,
				'capture_peer_cert' => true
			],static fn(mixed $value) : bool => is_null($value) === false),
		];
	}
	public function toSwooleConfig() : array {
		$protocols = defined('SWOOLE_SSL_TLSv1_3') ? array('1.0'=>SWOOLE_SSL_TLSv1,'1.1'=>SWOOLE_SSL_TLSv1_1,'1.2'=>SWOOLE_SSL_TLSv1_2,'1.3'=>SWOOLE_SSL_TLSv1_3) : array();
		$mask = 0;
		foreach($protocols as $version => $flag){
			if(version_compare(strval($version),$this->minVersion,'>=')){
				$mask |= $flag;
			}
		}
		return array_filter([
			'ssl_cert_file' => $this->certificateFile,
			'ssl_key_file' => $this->privateKeyFile,
			'ssl_passphrase' => $this->passphrase,
			'ssl_verify_peer' => $this->verifyPeer,
			'ssl_allow_self_signed' => $this->allowSelfSigned,
			'ssl_verify_depth' => $this->verifyDepth,
			'ssl_host_name' => ($this->verifyPeerName or $this->verifyPeer === false) ? $this->peerName : null,
			'ssl_cafile' => $this->caFile,
			'ssl_capath' => $this->caPath,
			'ssl_ciphers' => $this->ciphers,
			'ssl_protocols' => $mask > 0 ? $mask : null
		],static fn(mixed $value) : bool => is_null($value) === false);
	}
}

?>