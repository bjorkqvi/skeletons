import geo_parameters as gp
from geo_skeletons import PointSkeleton
from geo_skeletons.decorators import add_datavar, add_magnitude
import pytest
from geo_skeletons.errors import SkeletonError, ProjectionError, DirTypeError
import numpy as np
from geo_skeletons import logger 

#logger.set_verbose(True)
@pytest.fixture
def wind_cls():

    @add_magnitude(gp.wind.Wind)
    @add_datavar(gp.wind.YWind('v'))
    @add_datavar(gp.wind.XWind('u'))
    class Wind(PointSkeleton):
        pass
    
    return Wind


@pytest.fixture
def wind_cls_odir():

    @add_magnitude(gp.wind.Wind, direction=gp.wind.WindDirTo)
    @add_datavar(gp.wind.YWind('v'))
    @add_datavar(gp.wind.XWind('u'))
    class Wind(PointSkeleton):
        pass
    
    return Wind
def test_have_to_be_defined_using_metaparameter():
    data = PointSkeleton.add_datavar('u')(lon=10, lat=50)
    with pytest.raises(SkeletonError):
        data.set_from('u', {gp.wind.XWind: 0.1})


def test_set_trivial(wind_cls):
    data = wind_cls(lon=10, lat=50)
    
    data.set_from('u', {gp.wind.XWind: 0.4})
    np.testing.assert_almost_equal(data.u(), 0.4)

def test_set_trivial_dir(wind_cls):
    data = wind_cls(lon=10, lat=50)
    
    data.set_from('dd', {gp.wind.WindDir: 180})
    np.testing.assert_almost_equal(data.dd(), 180)

def test_set_opposite_dir(wind_cls):
    data = wind_cls(lon=10, lat=50)
    
    data.set_from('dd', {gp.wind.WindDirTo: 0})
    np.testing.assert_almost_equal(data.dd(), 180)

def test_set_opposite_dir2(wind_cls_odir):
    data = wind_cls_odir(lon=10, lat=50)
    
    data.set_from('dd', {gp.wind.WindDir: 0})
    np.testing.assert_almost_equal(data.dd(), 180)

def test_set_opposite_dir_wrong_param(wind_cls):
    data = wind_cls(lon=10, lat=50)
    
    with pytest.raises(ValueError):
        data.set_from('dd', {gp.ocean.CurrentDir: 0})

def test_set_opposite_dir_wrong_dir_type(wind_cls):
    data = wind_cls(lon=10, lat=50)
    
    data.set(gp.wind.WindDirTo, 0)
    np.testing.assert_almost_equal(data.dd(), 180)
    data.set(gp.wind.WindDirTo, 0, dir_type='to')
    np.testing.assert_almost_equal(data.dd(), 180)        
    with pytest.raises(DirTypeError):
        data.set(gp.wind.WindDirTo, 0, dir_type='from')

def test_set_opposite_dir_give_crs(wind_cls):
    data = wind_cls(lon=10, lat=50)
    
    data.set_from('dd', {gp.wind.WindDirTo: 0}, wrt=(33,'W'))
    np.testing.assert_almost_equal(data.dd(wrt=(33,'W')), 180)

def test_period_frequency():
    data = PointSkeleton.add_datavar(gp.wave.Tp)(lon=10, lat=50)
    data.set_from('tp', {gp.wave.Fp: 0.1})
    np.testing.assert_almost_equal(data.tp(), 10)

    data.set_from('tp', {gp.wave.Wp('wp'): 2*np.pi*0.1})
    np.testing.assert_almost_equal(data.tp(), 10)

def test_components_wrt_error_checks_lonlat_grid(wind_cls):
    lonlat = wind_cls(lon=10, lat=50)
    

    
    lonlat.set(gp.wind.XWind, 1, wrt='crs') 
    np.testing.assert_almost_equal(lonlat.u(), 1)
    
    lonlat.set(gp.wind.XWind, 1, wrt=(33,'W')) 
    lonlat.set(gp.wind.YWind, 2, wrt=(33,'W')) 
    np.testing.assert_almost_equal(lonlat.u(wrt=(33,'W')), 1)

    lonlat.set(gp.wind.EastWind, 0, wrt='crs') # 'crs' -> 'lonlat', so ok
    np.testing.assert_almost_equal(lonlat.u(), 0)
    

    with pytest.raises(ProjectionError):
        lonlat.set(gp.wind.EastWind, 1, wrt=(33,'W'))  # EastWind can't be given in any other reference than lonlat
def test_components_wrt_error_checks_utm_grid(wind_cls):
    utm = wind_cls(x=571666, y=5539109, crs=(32, 'U'))
    

    
    utm.set(gp.wind.XWind, 1, wrt='crs') 
    np.testing.assert_almost_equal(utm.u(), 1)

    utm.set(gp.wind.XWind, 2, wrt=(32,'U')) 
    np.testing.assert_almost_equal(utm.u(), 2)
    
    utm.set(gp.wind.XWind, 4, wrt=(33,'W')) 
    utm.set(gp.wind.YWind, 5, wrt=(33,'W')) 
    np.testing.assert_almost_equal(utm.u(wrt=(33,'W')), 4)

    with pytest.raises(ProjectionError):
        utm.set(gp.wind.EastWind, 0, wrt='crs') # 'crs' -> (32,'U'). EastWind can't be given in any other reference than lonlat
    
    

    with pytest.raises(ProjectionError):
        utm.set(gp.wind.EastWind, 1, wrt=(33,'W'))  # EastWind can't be given in any other reference than lonlat
    
    
    
    

def test_set_u_v_give_crs(wind_cls):
    data = wind_cls(x=571666, y=5539109, crs=(32, 'U'))
    data.set_u(0, wrt='lonlat')
    data.set_v(10, wrt='lonlat')
    u_rot, v_rot = data.u(), data.v()

    data.set_from('u', {gp.wind.XWind: 0, gp.wind.YWind: 10}, wrt='lonlat')

    np.testing.assert_almost_equal(data.u(), u_rot)
    np.testing.assert_almost_equal(data.v(), v_rot)

    np.testing.assert_almost_equal(data.u(wrt='lonlat'), 0)
    np.testing.assert_almost_equal(data.v(wrt='lonlat'), 10)


    np.testing.assert_almost_equal(data.u(), u_rot)
    np.testing.assert_almost_equal(data.v(), v_rot)



    data.set_from('u', {gp.wind.EastWind: 0, gp.wind.NorthWind: 10}, wrt='lonlat')
    np.testing.assert_almost_equal(data.u(wrt='lonlat'), 0)
    np.testing.assert_almost_equal(data.v(wrt='lonlat'), 10)
    np.testing.assert_almost_equal(data.u(), u_rot )
    np.testing.assert_almost_equal(data.v(), v_rot)
    with pytest.raises(ProjectionError):
        data.set_from('u', {gp.wind.EastWind: 0, gp.wind.NorthWind: 10}, wrt=(33,'W'))
def test_set_u_v(wind_cls):
    
    data = wind_cls(x=571666, y=5539109, crs=(32, 'U'))
    data.set_u(0, wrt='lonlat')
    data.set_v(10, wrt='lonlat')
    u_rot, v_rot = data.u(), data.v()

    data.set_from('u', {gp.wind.XWind: u_rot, gp.wind.YWind: v_rot})

    np.testing.assert_almost_equal(data.u(), u_rot)
    np.testing.assert_almost_equal(data.v(), v_rot)

    data.set('u', -1)
    data.set('v', -2)
    data.set_from('u', {gp.wind.EastWind: 0, gp.wind.NorthWind: 10})
    np.testing.assert_almost_equal(data.u(), u_rot)
    np.testing.assert_almost_equal(data.v(), -2)
    data.set_from('v', {gp.wind.EastWind: 0, gp.wind.NorthWind: 10})
    np.testing.assert_almost_equal(data.u(), u_rot)
    np.testing.assert_almost_equal(data.v(), v_rot)

def test_set_dir_from_dict_only(wind_cls):
    data = wind_cls(lon=10, lat=50)
    
    data.set_from_data({gp.wind.WindDir: 180, gp.wind.Wind: 10, gp.wind.XWind: 0})
    np.testing.assert_almost_equal(data.dd(), 180)
    np.testing.assert_almost_equal(data.ff(), 10)


    data = wind_cls(lon=10, lat=50)
    data.set_from_data({gp.wind.XWind: 3, gp.wind.YWind: 4})
    np.testing.assert_almost_equal(data.ff(), 5)
    data.set_from_data({gp.wind.XWind: 3, gp.wind.YWind: 3})
    np.testing.assert_almost_equal(data.dd(), 225)

    data.set_from_data({gp.wind.EastWind: -3, gp.wind.NorthWind: -3})
    np.testing.assert_almost_equal(data.dd(), 225-180)

    data.set_from_data({gp.wind.Wind:8, gp.wind.WindDir: 100})
    np.testing.assert_almost_equal(data.ff(), 8)
    np.testing.assert_almost_equal(data.dd(), 100)

    data = PointSkeleton.add_datavar(gp.wave.Tp)(lon=10, lat=50)
    data.set_from_data({gp.wave.Fp: 0.1})
    np.testing.assert_almost_equal(data.tp(), 10)

    data.set_from_data({gp.wave.Wp('wp'): 2*np.pi*0.1})
    np.testing.assert_almost_equal(data.tp(), 10)


    data = wind_cls(x=571666, y=5539109, crs=(32, 'U'))
    data.set_u(0, wrt='lonlat')
    data.set_v(10, wrt='lonlat')
    u_rot, v_rot = data.u(), data.v()
    data.set_from_data({gp.wind.XWind: u_rot, gp.wind.YWind: v_rot})

    np.testing.assert_almost_equal(data.u(), u_rot)
    np.testing.assert_almost_equal(data.v(), v_rot)

    data.set_u(-10)
    data.set_v(-10)

    data.set_from_data({gp.wind.EastWind: 0, gp.wind.NorthWind: 10})
    np.testing.assert_almost_equal(data.u(), u_rot)
    np.testing.assert_almost_equal(data.v(), v_rot)

    data.set_from_data({gp.wind.Wind:8, gp.wind.WindDir: 100})

    np.testing.assert_almost_equal(data.ff(), 8)
    np.testing.assert_almost_equal(data.dd(), 100)