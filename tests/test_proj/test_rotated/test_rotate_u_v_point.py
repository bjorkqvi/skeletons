from geo_skeletons.classes import WindGrid, Wind
import numpy as np
from geo_skeletons import logger 

#logger.set_verbose(True)
def test_reproj_southerly_winds_rotated_grid_lon0_0_u():
    proj4 = "+proj=laea +lat_0=90 +lon_0=0 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs"
    wind = Wind(lat=10, lon=np.linspace(-180,180, 181))
    wind.set_ff(10)
    wind.set_dd(180)
    rot_u = wind.u(wrt=proj4) 
    assert rot_u[0] == rot_u[-1]

    ind = np.where(wind.lon()==180)[0][0]
    np.testing.assert_almost_equal(rot_u[ind],0)

    ind = np.where(wind.lon()==0)[0][0]
    np.testing.assert_almost_equal(rot_u[ind],0)
    
        
    ind = np.where(wind.lon()==90)[0][0]
    np.testing.assert_almost_equal(rot_u[ind],-10)
    
    
    ind = np.where(wind.lon()==-90)[0][0]
    np.testing.assert_almost_equal(rot_u[ind],10)

    x, y = wind.xy(crs=proj4)
    ind = np.argmin(x)
    np.testing.assert_almost_equal(rot_u[ind],10)

    ind = np.argmax(x)
    np.testing.assert_almost_equal(rot_u[ind],-10)

    ind = np.argmin(y)
    np.testing.assert_almost_equal(rot_u[ind],0)

    ind = np.argmax(y)
    np.testing.assert_almost_equal(rot_u[ind],0)

def test_reproj_southerly_winds_rotated_grid_lon0_0_v():
    proj4 = "+proj=laea +lat_0=90 +lon_0=0 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs"
    wind = Wind(lat=10, lon=np.linspace(-180,180, 181))
    wind.set_ff(10)
    wind.set_dd(180)
    rot_v = wind.v(wrt=proj4) 
    assert rot_v[0] == rot_v[-1]

    ind = np.where(wind.lon()==180)[0][0]
    np.testing.assert_almost_equal(rot_v[ind],-10)

    ind = np.where(wind.lon()==0)[0][0]
    np.testing.assert_almost_equal(rot_v[ind],10)
    
        
    ind = np.where(wind.lon()==90)[0][0]
    np.testing.assert_almost_equal(rot_v[ind],0)
    
    
    ind = np.where(wind.lon()==-90)[0][0]
    np.testing.assert_almost_equal(rot_v[ind],0)

    x, y = wind.xy(crs=proj4)
    ind = np.argmin(x)
    np.testing.assert_almost_equal(rot_v[ind],0)

    ind = np.argmax(x)
    np.testing.assert_almost_equal(rot_v[ind],0)

    ind = np.argmin(y)
    np.testing.assert_almost_equal(rot_v[ind],10)

    ind = np.argmax(y)
    np.testing.assert_almost_equal(rot_v[ind],-10)

def test_reproj_southerly_winds_rotated_grid_lon0_20_u():
    proj4 = "+proj=laea +lat_0=90 +lon_0=-20 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs"
    wind = Wind(lat=10, lon=np.linspace(-180,180, 181))
    wind.set_ff(10)
    wind.set_dd(180)
    rot_u = wind.u(wrt=proj4) 
    assert rot_u[0] == rot_u[-1]

    ind = np.where(wind.lon()==180-20)[0][0]
    np.testing.assert_almost_equal(rot_u[ind],0)

    ind = np.where(wind.lon()==0-20)[0][0]
    np.testing.assert_almost_equal(rot_u[ind],0)
    
        
    ind = np.where(wind.lon()==90-20)[0][0]
    np.testing.assert_almost_equal(rot_u[ind],-10)
    
    
    ind = np.where(wind.lon()==-90-20)[0][0]
    np.testing.assert_almost_equal(rot_u[ind],10)

    x, y = wind.xy(crs=proj4)
    ind = np.argmin(x)
    np.testing.assert_almost_equal(rot_u[ind],10)

    ind = np.argmax(x)
    np.testing.assert_almost_equal(rot_u[ind],-10)

    ind = np.argmin(y)
    np.testing.assert_almost_equal(rot_u[ind],0)

    ind = np.argmax(y)
    np.testing.assert_almost_equal(rot_u[ind],0)


def test_reproj_southerly_winds_rotated_grid_lon0_20_v():
    proj4 = "+proj=laea +lat_0=90 +lon_0=-20 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs"
    wind = Wind(lat=10, lon=np.linspace(-180,180, 181))
    wind.set_ff(10)
    wind.set_dd(180)
    rot_v = wind.v(wrt=proj4) 
    assert rot_v[0] == rot_v[-1]

    ind = np.where(wind.lon()==180-20)[0][0]
    np.testing.assert_almost_equal(rot_v[ind],-10)

    ind = np.where(wind.lon()==0-20)[0][0]
    np.testing.assert_almost_equal(rot_v[ind],10)
    
        
    ind = np.where(wind.lon()==90-20)[0][0]
    np.testing.assert_almost_equal(rot_v[ind],0)
    
    
    ind = np.where(wind.lon()==-90-20)[0][0]
    np.testing.assert_almost_equal(rot_v[ind],0)

    x, y = wind.xy(crs=proj4)
    ind = np.argmin(x)
    np.testing.assert_almost_equal(rot_v[ind],0)

    ind = np.argmax(x)
    np.testing.assert_almost_equal(rot_v[ind],0)

    ind = np.argmin(y)
    np.testing.assert_almost_equal(rot_v[ind],10)

    ind = np.argmax(y)
    np.testing.assert_almost_equal(rot_v[ind],-10)


def test_reproj_southerly_winds_rotated_grid_utm_u():
    wind = Wind(lon=(20,20.2), lat=(58,58.1))
    wind.set_ff(10)
    wind.set_dd(180)
    assert wind.proj.utm() == (34, 'V')

    rot_u = wind.u(wrt=(34,'V')) 
    rot_v = wind.v(wrt=(34,'V')) 

    np.testing.assert_array_almost_equal(wind.u(), rot_u, decimal=1)
    np.testing.assert_array_almost_equal(wind.v(), rot_v, decimal=3)


def test_reproject_twice():
    proj4 = "+proj=laea +lat_0=90 +lon_0=0 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs"
    wind = Wind(lat=10, lon=np.linspace(40,50, 2))
    wind.set_ff(10)
    wind.set_dd(180)
    

    dd4 = wind.dd(wrt=proj4)


    wind_utm = wind.ravel(proj='xy')
    np.testing.assert_array_almost_equal(wind_utm.dd(wrt=proj4), dd4, decimal=5)
